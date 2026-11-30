/*
 * 样例 1：可通过核验的程序。
 * 不包含 __FILE__ 等依赖源码绝对路径的内容，两次不同目录下的 GCC 编译
 * 产物应当逐字节一致 -> 校验通过并开放下载。
 */
#include <stdio.h>

static int fib(int n)
{
    if (n < 2)
        return n;
    return fib(n - 1) + fib(n - 2);
}

int main(void)
{
    for (int i = 0; i < 10; i++)
        printf("fib(%d) = %d\n", i, fib(i));
    return 0;
}
