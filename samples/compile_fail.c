/*
 * 样例 3：编译失败的程序（预期 failed）。
 * 第 1 次编译即报错，服务会指明失败的是哪一次编译并回传 GCC 诊断；
 * 第 2 次编译不会执行。
 */
#include <stdio.h>

int main(void)
{
    printf("missing semicolon and undeclared symbol below\n")
    return not_defined;
}
