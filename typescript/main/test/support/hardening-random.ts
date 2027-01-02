import { type Random, randomFrom } from "./random.js";

export type Dice = Readonly<{
  /** A whole number from 0 up to `below`. */
  below: Random;
  /** True in about one of `one` cases. */
  oneIn: (one: number) => boolean;
  pick: <Item>(items: readonly Item[]) => Item;
}>;

export function diceFor(seed: number): Dice {
  // Spread the seeds, as neighbouring ones start this generator alike.
  const below = randomFrom((seed * 48_271) % 2_147_483_647);
  below(2);
  below(2);
  return {
    below,
    oneIn: (one) => below(one) === 0,
    pick: <Item>(items: readonly Item[]): Item => {
      const at = below(items.length);
      // Not `items[at]`: an item may be `undefined`.
      return items.reduce((picked, item, index) =>
        index === at ? item : picked,
      );
    },
  };
}
