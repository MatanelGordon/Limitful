export type Random = (below: number) => number;

/** A small generator, so that a failure can be repeated from its seed. */
export const randomFrom = (seed: number): Random => {
  let state = seed;
  return (below) => {
    state = (state * 1_103_515_245 + 12_345) % 2_147_483_648;
    // The low bits of this generator repeat quickly.
    return Math.floor((state / 2_147_483_648) * below);
  };
};
