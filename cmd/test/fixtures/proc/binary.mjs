// Writes bytes that are not valid UTF-8 to stdout and a few to stderr.
process.stdout.write(Buffer.from([0xff, 0xfe, 0x00, 0x41, 0xc3]));
process.stderr.write(Buffer.from([0x80, 0x42]));
