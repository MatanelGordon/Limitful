import type { Job } from "./job.js";

/** A doubly linked list of jobs, so a cancelled job leaves the middle in constant time. */
export class JobList {
  first: Job | undefined;
  last: Job | undefined;
  length = 0;

  append(job: Job): void {
    this.#insertAfter(this.last, job);
  }

  /** Puts a job back where its sequence belongs. */
  restore(job: Job): void {
    let before: Job | undefined;
    let next = this.first;
    while (next !== undefined && next.sequence < job.sequence) {
      before = next;
      next = next.next;
    }
    this.#insertAfter(before, job);
  }

  remove(job: Job): void {
    if (job.list !== this) return;
    if (job.previous === undefined) this.first = job.next;
    else job.previous.next = job.next;
    if (job.next === undefined) this.last = job.previous;
    else job.next.previous = job.previous;
    job.previous = undefined;
    job.next = undefined;
    job.list = undefined;
    this.length--;
  }

  /** The job that was just yielded may be removed while iterating. */
  *[Symbol.iterator](): IterableIterator<Job> {
    let job = this.first;
    while (job !== undefined) {
      const { next } = job;
      yield job;
      job = next;
    }
  }

  #insertAfter(previous: Job | undefined, job: Job): void {
    const next = previous === undefined ? this.first : previous.next;
    job.previous = previous;
    job.next = next;
    job.list = this;
    if (previous === undefined) this.first = job;
    else previous.next = job;
    if (next === undefined) this.last = job;
    else next.previous = job;
    this.length++;
  }
}
