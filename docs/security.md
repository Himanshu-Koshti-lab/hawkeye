# Security

There is **no sign-in yet**. Anyone who can reach port 8095 can create, delete and purge topics and clean brokers on
every writable cluster. Keep it on localhost or a trusted network, and mark shared or production clusters `read-only`.
Adding authentication (as in Red Skull) is the first item on the roadmap.

What else to set before a shared or production deployment: [Taking it to production](initialsetup.md#taking-it-to-production).
