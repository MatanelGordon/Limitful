declare const durationBrand: unique symbol;

/** A span of time in milliseconds. Create one with {@link milliseconds}, {@link seconds} or {@link minutes}. */
export type Duration = number & { readonly [durationBrand]: "Duration" };

function duration(value: number, unit: string, scale: number): Duration {
  if (!Number.isFinite(value) || value < 0) {
    throw new RangeError(
      `${unit}(${value}) is not a duration. Pass a finite number that is zero or greater.`,
    );
  }
  return (value * scale) as Duration;
}

/** Creates a {@link Duration} from milliseconds. */
export const milliseconds = (value: number): Duration =>
  duration(value, "milliseconds", 1);

/** Creates a {@link Duration} from seconds. */
export const seconds = (value: number): Duration =>
  duration(value, "seconds", 1_000);

/** Creates a {@link Duration} from minutes. */
export const minutes = (value: number): Duration =>
  duration(value, "minutes", 60_000);
