return {
  inject: ['timer'],
  apply(ctx) {
    let count = 0;
    const debounced = ctx.debounce(() => ctx.provide('timerDebounced', { count: ++count }), 20);
    harness.handle('fire', () => { debounced(); debounced(); return true; });
  }
};