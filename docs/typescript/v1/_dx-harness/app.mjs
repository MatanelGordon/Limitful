// The part of app.d.ts that the examples which are run need.
let requests = 0;
Object.assign(globalThis, {
  fetchUser: async ({ userId }) => ({ id: userId, name: `User ${++requests}` }),
  requestCount: () => requests,
  render: () => {},
  report: (error) => {
    throw new Error("The example failed", { cause: error });
  },
});
