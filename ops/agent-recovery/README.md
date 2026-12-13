# Historical agent recovery measurements

[Recorded results](measured.json) cover an earlier loopback S3 drill. A worker died after an emulated remote command was accepted. Its replacement recovered the original result and verified cleanup. The fixture simulated command acceptance and completion.

The current worker runs commands in offline guests. Use the [guest recovery drill](../demo/README.md#offline-guest-recovery) to reproduce worker and owner replacement on SQLite or the replicated log.
