// 极简中间件链：use(fn) 注册 (ctx, next) => Promise；按注册顺序执行，
// 前置中间件调用 await next() 进入后置模块，后置模块是终点（不再调用 next）。

export class MiddlewareChain {
  constructor() {
    /** @type {Array<(ctx:any, next:()=>Promise<void>)=>Promise<void>|void>} */
    this.middlewares = [];
  }

  use(fn) {
    this.middlewares.push(fn);
    return this;
  }

  async run(ctx) {
    const middlewares = this.middlewares;
    let index = 0;

    const dispatch = async () => {
      const fn = middlewares[index];
      index += 1;
      if (!fn) return;
      await fn(ctx, dispatch);
    };

    await dispatch();
  }
}
