# 从零推导分布式系统的挑战

以一个账户余额服务为例，从一台机器出发，分十一步推导分布式系统会遇到的问题和对策。
内容讲的是一般的分布式系统，不针对本仓库的代码。

- `从零推导分布式系统的挑战.epub`：电子书，可在 Kindle（经“发送到 Kindle”）、Kobo、文石、Apple Books 等阅读器上阅读
- `book.md`：正文源文件
- `meta.yaml`：书名、语言等元数据
- `style.css`：电子书样式

修改 `book.md` 后，在本目录重新生成：

```
LC_ALL=C.UTF-8 pandoc meta.yaml book.md -f markdown -o 从零推导分布式系统的挑战.epub \
  --toc --toc-depth=1 --split-level=1 --css=style.css
```

注意：粗体的结尾 `**` 不要紧跟在中文标点后面再接文字（如 `**结论。**接着`），
pandoc 不会把它识别为粗体；把标点移到 `**` 外面（`**结论**。接着`）。
