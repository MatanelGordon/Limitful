// Turns a stream of byte chunks into whole lines. A partial line is held until its newline
// arrives (or `flush` at exit); multi-byte characters split across chunks stay whole.

import { StringDecoder } from 'node:string_decoder';

export interface LineSplitter {
  push(chunk: Buffer): void;
  flush(): void;
}

export function createLineSplitter(emit: (line: string) => void): LineSplitter {
  const decoder = new StringDecoder('utf8');
  let pending = '';
  const emitLine = (line: string): void => {
    emit(line.endsWith('\r') ? line.slice(0, -1) : line);
  };
  return {
    push(chunk) {
      pending += decoder.write(chunk);
      let newline = pending.indexOf('\n');
      while (newline !== -1) {
        emitLine(pending.slice(0, newline));
        pending = pending.slice(newline + 1);
        newline = pending.indexOf('\n');
      }
    },
    flush() {
      pending += decoder.end();
      if (pending.length > 0) emitLine(pending);
      pending = '';
    },
  };
}
