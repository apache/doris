# Iceberg encrypted Avro fixtures

`GenerateEncryptedAvro.java` uses Apache Iceberg 1.12.0 `Avro.write` and
`AesGcmOutputFile`, then independently reads every field using `AesGcmInputFile`
and `Avro.read`. Run it with the Iceberg connector test classpath and a new output
directory. The generator refuses to overwrite fixtures; SDK nonces and OCF sync
markers are random, so regenerated files have equivalent values but different hashes.

All keys in `manifest.json` are public synthetic test values. Each role has its own
key and AAD: data uses AES-128, position deletes AES-192, and equality deletes AES-256.
The position records refer to the logical Iceberg path `data.avro` and positions
1 and 2; equality records delete ids 2 and 3. The four data records have ids 1–4
and 384 KiB string payloads filled with A–D. The surviving ids are 1 and 4.

The uncompressed data OCF spans two AGS1 authentication blocks. Tests retain the
trusted ciphertext length in the file descriptor while reading OCF split offsets
and absolute row positions in plaintext coordinates. Wrong independent keys/AADs,
modified tags, truncated descriptors and cancelled scans must fail without
publishing an incomplete delete cache entry. The plain OCF is a control for the
same logical values.
