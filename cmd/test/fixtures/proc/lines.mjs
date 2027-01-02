// Writes output in awkward pieces: a line split over writes, and a last line with no newline.
const out = process.stdout;
const err = process.stderr;
out.write('hel', () => {
  out.write('lo\nwor', () => {
    err.write('oops\n', () => {
      out.write('ld\nlast-no-newline');
    });
  });
});
