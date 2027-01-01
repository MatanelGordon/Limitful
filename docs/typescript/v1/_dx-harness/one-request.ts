// Runs at the end of the README example that reads one call twice.
if (user !== sameUser) throw new Error("The two reads gave different users");
// The three blocks submit three calls. Reading the last one twice adds none.
if (requestCount() !== 3) throw new Error(`${requestCount()} requests`);
