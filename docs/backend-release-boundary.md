# Backend wheel and historical development tools

The backend release candidate is a Python wheel built from `pyproject.toml` with
`setup.py`'s module filter. Supported `app.native_intelligence` runtime modules
remain in the wheel. The 18 historical executables listed in the batch-16
inventory are excluded; their source and historical evidence remain in place.
The filter rejects a reused build directory containing a legacy module.

**Historical checkout utilities are not approved for execution.** Several can
mutate databases without independently verifying target identity. Wheel
exclusion does not protect source-checkout execution or constitute a database
safety guard. Do not run them until a separately reviewed guard or an isolated
execution procedure is qualified. No test credentials, private research data,
internal matrices or review artifacts are authorized release material.

The frontend is built separately. The local release build substitutes an empty module for private `research.json` and disables its navigation. The private data is not distributed. This restricted local acceptance is not production approval. Infrastructure Compose is not an app build.

The source-checkout policy now rejects database-associated historical utility
entry points and their callable helpers unconditionally, before connection or
mutation. There is no environment-variable override. The offline benchmark
and its pure statistics helpers remain available. Existing historical scripts
are development evidence, not supported recovery or financial operations.
