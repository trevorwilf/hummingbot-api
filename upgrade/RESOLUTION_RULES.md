# How the merge of upstream 0894adb into the fork was resolved

| File | Rule | Audited by |
|---|---|---|
| .gitignore | both sides | API-1.1 |
| Dockerfile | upstream's uv image, plus the fork's alembic.ini, alembic and scripts | API-1.1 |
| environment.yml | removed, as upstream did; Alembic moved to pyproject.toml | API-1.1 |
| bots/controllers/generic/stat_arb.py | removed, as upstream did; the engine's copy counts | API-1.1 |
| database/models.py, database/__init__.py, database/repositories/__init__.py | both sides | API-1.2 |
| database/connection.py | the fork's check at start-up; upstream's start-up migrations left out | API-1.2 |
| database/repositories/order_repository.py | the fork's fill accounting in all three places | API-1.3 |
| database/repositories/bot_run_repository.py | the fork's retirement evidence | API-2.1 |
| services/bots_orchestrator.py | the fork's retirement steps, with upstream's single name for bot and container | API-2.1 |
| services/docker_service.py | the fork's staging, promotion and network mode, with upstream's failure answers and instance folder; upstream's check of controller file names moved into the fork's staging helper; upstream's second copy loop left out | API-2.2 |
| models/bot_orchestration.py | upstream's public name check with the fork's resume checks | API-2.2 |
| main.py | the fork's rate limiter with the two missing imports; upstream's handler for invalid requests | API-2.3 |
| utils/mqtt_manager.py | both imports | API-2.1 |

Files that merged without a conflict can still disagree in meaning. Each phase also reads the callers of what it changes.
