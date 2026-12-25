import hashlib
import logging
import os
import posixpath
import shutil
import tarfile
from typing import Any, Callable, Dict, Optional, Tuple

import boto3
from botocore.exceptions import NoCredentialsError

logger = logging.getLogger(__name__)

# Size and SHA-256 of a file. A link has the size 0 and its target.
File = Tuple[int, str]
# The files of an instance by their path in it. Below data/ there is no link.
Contents = Dict[str, File]


class ArchiveError(Exception):
    """The archive is not known to hold everything that the instance folder holds."""


def _read_file(file) -> File:
    digest = hashlib.file_digest(file, "sha256").hexdigest()
    return file.tell(), digest


def _read_path(path: str) -> File:
    with open(path, "rb") as file:
        return _read_file(file)


def _folder_contents(folder: str) -> Contents:
    def refuse(error):
        raise error  # os.walk leaves out a folder that it cannot read

    contents = {}
    for root, folders, files in os.walk(folder, onerror=refuse):
        for name in files + [name for name in folders if os.path.islink(os.path.join(root, name))]:
            path = os.path.join(root, name)
            relative = os.path.relpath(path, folder).replace(os.sep, "/")
            if os.path.islink(path):
                if f"{relative}/".startswith("data/"):
                    # Its content would not be in the archive, and the link can lead into the folder that is deleted.
                    raise ArchiveError(f"'{relative}' is a link, not a state file or a journal itself")
                contents[relative] = (0, f"-> {os.readlink(path)}")
            else:
                contents[relative] = _read_path(path)
    return contents


def _tar_contents(path: str) -> Contents:
    contents = {}
    with tarfile.open(path, "r:gz") as tar:
        for member in tar:
            if member.isdir():
                continue
            relative = posixpath.normpath(member.name)
            if member.issym():
                contents[relative] = (0, f"-> {member.linkname}")
            else:
                with tar.extractfile(member) as file:
                    contents[relative] = _read_file(file)
    return contents


def _compare(instance: Contents, archive: Contents):
    """Raises an ArchiveError that names the files, unless both hold the same ones."""
    differences = [f"{len(names)} {what} ({', '.join(sorted(names)[:5])})" for what, names in (
        ("missing", instance.keys() - archive.keys()),
        ("too many", archive.keys() - instance.keys()),
        ("changed", {name for name in instance.keys() & archive.keys() if instance[name] != archive[name]}),
    ) if names]
    if differences:
        raise ArchiveError(f"The archive is not a copy of the instance folder: {'; '.join(differences)}")


def _summary(contents: Contents) -> Dict[str, Any]:
    """What is kept in the evidence of a retirement. The state files and the purse journals are below data/."""
    return {
        "files": len(contents),
        "bytes": sum(size for size, _ in contents.values()),
        "sha256": {name: digest for name, (_, digest) in sorted(contents.items()) if name.startswith("data/")},
    }


class BotArchiver:
    """Writes the archive of an instance folder and reads it back. Only then the folder is deleted. When anything fails
    before that, the folder stays as it is and the error is raised: the caller must not remove the container then.

    ``before_delete`` is called when the archive is complete and right before the folder goes. It raises when the folder
    has to stay, for example because the bot runs again. A local archive is then withdrawn: the bot may go on, and its
    next archive would go into this one.

    Both ways return the number of files, their size, and the SHA-256 of each file below data/."""

    def __init__(self, aws_access_key_id=None, aws_secret_access_key=None, default_bucket_name=None):
        if aws_access_key_id and aws_secret_access_key:
            self.s3 = boto3.client('s3', aws_access_key_id=aws_access_key_id,
                                   aws_secret_access_key=aws_secret_access_key)
            self.default_bucket_name = default_bucket_name
        else:
            self.s3 = None
            self.default_bucket_name = None

    def archive_and_upload(self, instance_name, instance_dir, bucket_name=None,
                           before_delete: Optional[Callable[[], None]] = None):
        if not self.s3:
            raise ValueError("AWS S3 credentials are not provided.")

        if bucket_name is None:
            bucket_name = self.default_bucket_name

        archive_name = f"{instance_name}_archive.tar.gz"
        archive_path = os.path.join('bots', 'archived', archive_name)
        contents, written = self._compress_and_read_back(instance_dir, archive_path)

        try:
            self.s3.upload_file(archive_path, bucket_name, archive_name)
        except NoCredentialsError:
            # Nothing was uploaded. The caller must not take this for an archive: it
            # removes the container after one.
            logger.error("Credentials not available for AWS S3.")
            raise
        self._read_back_from_s3(written, f"{archive_path}.from_s3", bucket_name, archive_name)
        logger.info(f"Archive {archive_name} uploaded successfully to S3.")
        os.remove(archive_path)  # Remove the local archive file
        # When this raises, the object stays in S3. The next attempt writes it again under the same name.
        self._look_once_more(instance_dir, contents, before_delete)
        self._delete_instance(instance_dir)
        return _summary(contents)

    def _read_back_from_s3(self, written: File, copy_path, bucket_name, archive_name):
        """``written`` is the archive as it was when it was compared with the instance folder. The local file is not read
        again for this: it can have been damaged before the upload, and S3 then holds the same damage."""
        try:
            self.s3.download_file(bucket_name, archive_name, copy_path)
            if _read_path(copy_path) != written:
                raise ArchiveError(f"S3 does not hold the archive that was written as {archive_name}")
        finally:
            if os.path.exists(copy_path):
                os.remove(copy_path)

    @staticmethod
    def compress_directory(source_dir, output_path):
        shutil.make_archive(output_path.replace('.tar.gz', ''), 'gztar', source_dir)
        logger.info(f"Compressed {source_dir} into {output_path}")

    def _compress_and_read_back(self, instance_dir, archive_path) -> Tuple[Contents, File]:
        """What is in the archive, and the archive file itself."""
        try:
            self.compress_directory(instance_dir, archive_path)
            # Before the contents, so that a change between the two readings cannot go unnoticed.
            written = _read_path(archive_path)
            contents = _tar_contents(archive_path)
            _compare(_folder_contents(instance_dir), contents)
        except BaseException:
            if os.path.exists(archive_path):
                os.remove(archive_path)  # nobody must take it for the archive
            raise
        return contents, written

    @staticmethod
    def _partial_path(archive_path) -> str:
        """Where a copy is that is not an archive yet, or not any more. utils/file_system.py hides this name."""
        folder, name = os.path.split(archive_path)
        return os.path.join(folder, f".{name}.partial")

    @staticmethod
    def _holds(archive_path, instance: Contents) -> bool:
        """Whether there is an archive with exactly these files. One that cannot be read is not known to be one."""
        try:
            return os.path.isdir(archive_path) and _folder_contents(archive_path) == instance
        except (OSError, ArchiveError):
            return False

    @classmethod
    def _copy_and_read_back(cls, instance_dir, archive_path) -> Tuple[Contents, str]:
        """What is in the archive, and where it is."""
        if os.path.isdir(archive_path):
            nested_path = os.path.join(archive_path, os.path.basename(instance_dir))
            instance = _folder_contents(instance_dir)
            for path in (archive_path, nested_path):
                if cls._holds(path, instance):
                    logger.info(f"{path} is a complete archive of {instance_dir}, from an attempt that was interrupted")
                    return instance, path
            # The second archive of a name goes into the first one. resume_service knows this.
            archive_path = nested_path
        if os.path.lexists(archive_path):
            raise ArchiveError(f"'{archive_path}' is there already, it is not overwritten")
        partial_path = cls._partial_path(archive_path)
        shutil.rmtree(partial_path, ignore_errors=True)  # of an attempt that was interrupted
        try:
            shutil.copytree(instance_dir, partial_path, symlinks=True)
            contents = _folder_contents(partial_path)
            # The folder is read after the copy, so that a change during the copy is found too.
            _compare(_folder_contents(instance_dir), contents)
            os.rename(partial_path, archive_path)
        except BaseException:
            shutil.rmtree(partial_path, ignore_errors=True)
            raise
        return contents, archive_path

    def archive_locally(self, instance_name, instance_dir, compress=False,
                        before_delete: Optional[Callable[[], None]] = None):
        if compress:
            archive_path = os.path.join('bots', 'archived', f"{instance_name}_archive.tar.gz")
            contents, _ = self._compress_and_read_back(instance_dir, archive_path)
        else:
            contents, archive_path = self._copy_and_read_back(
                instance_dir, os.path.join('bots', 'archived', instance_name))
        try:
            if hasattr(os, "sync"):
                os.sync()  # the copy has to be on the disk before the original goes
            self._look_once_more(instance_dir, contents, before_delete)
        except BaseException:
            self._withdraw(archive_path)  # nothing of the folder is deleted yet
            raise
        self._delete_instance(instance_dir)
        return _summary(contents)

    @staticmethod
    def _look_once_more(instance_dir, contents: Contents, before_delete: Optional[Callable[[], None]]):
        """An upload takes long. A bot that was started again meanwhile has written what the archive does not hold."""
        _compare(_folder_contents(instance_dir), contents)
        if before_delete is not None:
            before_delete()

    @classmethod
    def _withdraw(cls, archive_path):
        """Takes back a local archive whose folder stays. An interruption leaves no half archive under its name."""
        try:
            if os.path.isdir(archive_path):
                partial_path = cls._partial_path(archive_path)
                shutil.rmtree(partial_path, ignore_errors=True)
                os.rename(archive_path, partial_path)
                shutil.rmtree(partial_path)
            else:
                os.remove(archive_path)
        except OSError as e:
            logger.error(f"The folder of the bot stays, but its archive {archive_path} could not be taken back: {e}")

    @staticmethod
    def _delete_instance(instance_dir):
        """Takes the name away first: an interruption must not leave half a folder under the name of the bot."""
        folder, name = os.path.split(instance_dir)
        archived_path = os.path.join(folder, f".{name}.archived")
        os.rename(instance_dir, archived_path)
        try:
            shutil.rmtree(archived_path)
        except OSError as e:
            logger.warning(f"The archive of {name} is complete, but {archived_path} could not be deleted: {e}")
