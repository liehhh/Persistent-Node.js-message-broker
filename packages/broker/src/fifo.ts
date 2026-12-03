/**
 * First-in, first-out queue with amortized O(1) push and shift.
 *
 * `Array.prototype.shift()` is O(n) on a large array, so this keeps a head index instead.
 * Consumed slots are cleared immediately, so removed items can be garbage collected, and the
 * backing array is trimmed once at least half of it is consumed space.
 */
export class Fifo<T extends object> {
  static readonly #COMPACT_THRESHOLD = 1024;

  #items: (T | undefined)[] = [];
  #head = 0;

  get size(): number {
    return this.#items.length - this.#head;
  }

  /** The next item without removing it. */
  peek(): T | undefined {
    return this.#items[this.#head];
  }

  push(item: T): void {
    this.#items.push(item);
  }

  shift(): T | undefined {
    if (this.#head === this.#items.length) return undefined;

    const item = this.#items[this.#head];
    this.#items[this.#head] = undefined;
    this.#head++;

    if (this.#head === this.#items.length) {
      this.#items = [];
      this.#head = 0;
    } else if (this.#head >= Fifo.#COMPACT_THRESHOLD && this.#head * 2 >= this.#items.length) {
      this.#items = this.#items.slice(this.#head);
      this.#head = 0;
    }
    return item;
  }
}
