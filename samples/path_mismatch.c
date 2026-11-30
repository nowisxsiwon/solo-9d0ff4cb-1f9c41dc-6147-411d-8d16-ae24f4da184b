/*
 * 样例 2：产物不一致的程序（预期 mismatch）。
 * __FILE__ 会把传给 GCC 的源码绝对路径嵌入可执行文件；两次编译的
 * 绝对路径分别是 .../build1/source.c 与 .../build2/source.c，
 * 因此二进制必然不同，服务会报告首个差异位置（字节偏移）。
 */
#include <stdio.h>

int main(void)
{
    printf("compiled from: %s\n", __FILE__);
    return 0;
}
