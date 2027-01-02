/** Only what the leak test uses. The types of Node.js would also hide its use in `src`. */
declare module "node:v8" {
  export function setFlagsFromString(flags: string): void;
}

declare module "node:vm" {
  export function runInNewContext(code: string): unknown;
}
