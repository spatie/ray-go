# PHP protocol fixture

`php-wire.json` and `content.txt` are copied unchanged from `spatie/ray-rust` commit `8ae8e2609e1273da7d426b3facc9eba314845b3b`, under its MIT license, copyright Spatie.

The fixture was captured from the actual PHP client at `spatie/ray` commit `dd0a28063c15e847f5d67a5855c97c273ddfe693`. That is also the PHP revision used for this port. Its generating scenario and HTTP capture script are in `tests/protocol/php.php` and `tests/protocol/compare.py` in the Rust repository. These are source observations, not Go-generated expectations.

`TestPHPProtocol` sends the equivalent scenario through a real HTTP capture server. It normalizes runtime-specific origins and version metadata, while separately checking that origin fields exist. It retains project metadata and UUID relationships. It compares embedded JSON semantically because Go sorts map keys and uses different Unicode and slash escaping. It excludes the two PHP DOM XML formatting cases, which differ intentionally and are tested separately using Go output expectations.

This proves protocol compatibility for the exercised cases, not visual rendering in the desktop app. The original capture can be regenerated using the Rust repository's script and a PHP checkout with Composer dependencies installed. PHP is not needed for the normal Go test suite.
