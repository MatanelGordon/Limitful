/** Only what the tests use. The types of Node.js would also hide its use in `src`. */
declare module "node:async_hooks" {
  export class AsyncLocalStorage<Store> {
    run<Value>(store: Store, callback: () => Value): Value;
    getStore(): Store | undefined;
  }
}
