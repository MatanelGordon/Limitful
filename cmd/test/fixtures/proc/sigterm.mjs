// Ends itself with SIGTERM (POSIX only).
process.kill(process.pid, 'SIGTERM');
setInterval(() => undefined, 1000);
