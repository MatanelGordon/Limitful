// output.mjs <stdoutBytes> <stderrBytes>: writes that many 'x' bytes, then a last line, exit 0.
const [out, err] = [Number(process.argv[2] ?? 0), Number(process.argv[3] ?? 0)];
const chunk = 'x'.repeat(64 * 1024);
function write(stream, total, done) {
  let left = total;
  (function pump() {
    while (left > 0) {
      const n = Math.min(left, chunk.length);
      left -= n;
      if (!stream.write(chunk.slice(0, n))) return void stream.once('drain', pump);
    }
    done();
  })();
}
write(process.stdout, out, () => write(process.stderr, err, () => undefined));
