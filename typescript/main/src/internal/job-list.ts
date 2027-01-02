import type { Job } from "./job.js";

/** What an object needs to be in one {@link JobList} at a time. */
export type Linked<Self extends Linked<Self>> = {
  /** Grows with the order of submission. */
  readonly sequence: number;
  previous: Self | undefined;
  next: Self | undefined;
  list: JobList<Self> | undefined;
};

/** A doubly linked list of jobs, so a cancelled job leaves the middle in constant time. */
export class JobList<Member extends Linked<Member> = Job> {
  first: Member | undefined;
  last: Member | undefined;
  length = 0;

  append(job: Member): void {
    this.#insertAfter(this.last, job);
  }

  /** Puts a job back where its sequence belongs. */
  restore(job: Member): void {
    let before: Member | undefined;
    let next = this.first;
    while (next !== undefined && next.sequence < job.sequence) {
      before = next;
      next = next.next;
    }
    this.#insertAfter(before, job);
  }

  remove(job: Member): void {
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
  *[Symbol.iterator](): IterableIterator<Member> {
    let job = this.first;
    while (job !== undefined) {
      const { next } = job;
      yield job;
      job = next;
    }
  }

  #insertAfter(previous: Member | undefined, job: Member): void {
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
