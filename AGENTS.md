# Working in this repo

## Only what others can use

This repository is open source. Everything in it must be usable by someone who does not run our machines.

- Code that serves one deployment belongs here only when it is generic: it takes hosts, names, labels, users, paths and sizes from config or arguments, with an example file of placeholders.
- Never write a specific deployment into this repo: its host or server names, its scale-set names or labels, addresses, account or user names, or its own operator steps. Docs and tests use placeholders.
- Before you add a file or a line, ask: could someone without our machines use this? If not, make it generic first.
