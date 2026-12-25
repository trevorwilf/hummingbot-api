# Files that the ladder of the running build has written

`state.json` and `state.purse.json` were written on 2026-12-24 by the ladder and the purse journal of the engine commit `565c64b22`, the one that runs on the
owner's NAS (SHA-256 of the two source files, with LF: `c2e7ce9e78098162...` and `0e95d9e7810d2026...`). The controller ran in a container without a network against
made-up prices, balances and fills: a declared deposit, a purchase, a sale, a stop, a start with a reseed, a purchase and a stop. No number is from an account.

They must not be edited. `.gitattributes` keeps their bytes.
