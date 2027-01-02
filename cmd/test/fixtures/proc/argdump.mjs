// Prints its arguments as JSON: the proof that each value arrived as exactly one argument.
process.stdout.write(JSON.stringify(process.argv.slice(2)));
