// One cancellable wake per runtime owner. Long deadlines are rechecked after Node's timer limit.
export class Deadline {
  private timer?: ReturnType<typeof setTimeout>;
  private due?: number;

  constructor(private readonly keepAlive = false) {}

  arm(due: number | undefined, now: number, wake: () => void): void {
    if (this.due === due) return;
    this.clear();
    if (due === undefined) return;
    this.due = due;
    this.timer = setTimeout(() => {
      this.clear();
      wake();
    }, Math.min(2_147_483_647, Math.max(1, due - now)));
    if (!this.keepAlive) this.timer.unref();
  }

  clear(): void {
    clearTimeout(this.timer);
    this.timer = undefined;
    this.due = undefined;
  }
}
