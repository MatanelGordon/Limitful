import { describe, expect, it } from 'vitest';
import { createCapture } from '../../src/exec/capture.js';
import { createLineSplitter } from '../../src/exec/lines.js';

describe('createCapture', () => {
  it('keeps everything under the cap', () => {
    const capture = createCapture(100);
    capture.push(Buffer.from('abc'));
    capture.push(Buffer.from('def'));
    const { data, truncated } = capture.result();
    expect(data.toString()).toBe('abcdef');
    expect(truncated).toBe(false);
  });

  it('truncates exactly at the cap, flags it, and keeps accepting (discarding) input', () => {
    const capture = createCapture(5);
    capture.push(Buffer.from('abc'));
    capture.push(Buffer.from('defgh'));
    capture.push(Buffer.from('ijk'));
    const { data, truncated } = capture.result();
    expect(data.toString()).toBe('abcde');
    expect(truncated).toBe(true);
  });

  it('is not truncated when the output is exactly the cap', () => {
    const capture = createCapture(3);
    capture.push(Buffer.from('abc'));
    expect(capture.result().truncated).toBe(false);
  });

  it('returns an empty buffer for no output', () => {
    expect(createCapture(10).result().data.length).toBe(0);
  });
});

describe('createLineSplitter', () => {
  const collect = () => {
    const lines: string[] = [];
    return { lines, splitter: createLineSplitter((line) => lines.push(line)) };
  };

  it('assembles lines split across chunks and holds the partial line', () => {
    const { lines, splitter } = collect();
    splitter.push(Buffer.from('hel'));
    splitter.push(Buffer.from('lo\nwor'));
    expect(lines).toEqual(['hello']);
    splitter.push(Buffer.from('ld\n'));
    expect(lines).toEqual(['hello', 'world']);
  });

  it('flushes the partial line at the end, once', () => {
    const { lines, splitter } = collect();
    splitter.push(Buffer.from('tail'));
    splitter.flush();
    splitter.flush();
    expect(lines).toEqual(['tail']);
  });

  it('emits nothing for an empty flush and keeps blank lines', () => {
    const { lines, splitter } = collect();
    splitter.push(Buffer.from('a\n\nb\n'));
    splitter.flush();
    expect(lines).toEqual(['a', '', 'b']);
  });

  it('removes the carriage return of CRLF line ends', () => {
    const { lines, splitter } = collect();
    splitter.push(Buffer.from('a\r\nb\r\n'));
    expect(lines).toEqual(['a', 'b']);
  });

  it('does not break a multi-byte character split across chunks', () => {
    const { lines, splitter } = collect();
    const snowman = Buffer.from('\u2603\n');
    splitter.push(snowman.subarray(0, 1));
    splitter.push(snowman.subarray(1));
    expect(lines).toEqual(['\u2603']);
  });
});
