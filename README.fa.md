<div align="center" dir="rtl">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/banner-dark.svg">
    <img src="assets/banner-light.svg" width="540" alt="Papilio Redis">
  </picture>
  <h1>Papilio Redis</h1>
  <p dir="ltr">
    <a href="https://github.com/PapilioAPI/papilio-redis/blob/main/CHANGELOG.md"><img alt="Repository version 0.0.1" src="https://img.shields.io/badge/version-0.0.1-2458B8"></a>
    <a href="https://pypi.org/project/papilio-redis/"><img alt="PyPI" src="https://img.shields.io/pypi/v/papilio-redis?color=2458B8"></a>
    <a href="https://t.me/papilio_framework"><img alt="Papilio Telegram channel" src="https://img.shields.io/badge/Telegram-Papilio-26A5E4?logo=telegram&amp;logoColor=white"></a>
    <a href="https://pypi.org/project/papilio-redis/"><img alt="Python 3.11+" src="https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&amp;logoColor=white"></a>
    <a href="https://github.com/PapilioAPI/papilio-redis/blob/main/LICENSE"><img alt="MIT license" src="https://img.shields.io/badge/license-MIT-7C3AED"></a>
  </p>
  <p>
    <a href="https://github.com/PapilioAPI/papilio-redis/tree/main/docs">مستندات</a> ·
    <a href="https://github.com/PapilioAPI/papilio-redis/releases">انتشارها</a> ·
    <a href="https://github.com/PapilioAPI/papilio-redis/blob/main/CHANGELOG.md">تغییرات</a> ·
    <a href="https://github.com/PapilioAPI/papilio-redis/blob/main/CONTRIBUTING.md">مشارکت</a> ·
    <a href="https://github.com/PapilioAPI/papilio-redis/issues">گزارش مشکل</a> ·
    <a href="https://github.com/PapilioAPI/papilio-redis/blob/main/README.md">English</a>
  </p>
</div>

<div dir="rtl">

کار با Redis و Valkey، ذخیره‌سازی نوع‌دار و الگوریتم‌های اتمیک سمت سرور.

کلاینت را در طول پردازش باز نگه دارید. خروجی متنی یا بایتی را هنگام اتصال انتخاب کنید و در پایان استخر اتصال را ببندید.

## نصب

<div dir="ltr">

```sh
python -m pip install papilio-redis
```

</div>

## نمونهٔ استفاده

نشانی Redis یا Valkey را به read_name بدهید. کلید پس از ۳۰ ثانیه منقضی می‌شود و get مقدار متنی برمی‌گرداند.

<div dir="ltr">

```python
from papilio_redis import Client


async def read_name(url: str) -> str | None:
    async with Client.from_url(url, decode_responses=True) as db:
        await db.set("catalog:name", "Keyboard", px=30_000)
        return await db.get("catalog:name")
```

</div>

## امکانات اختیاری

`dishka`, `models`

<div dir="ltr">

```sh
python -m pip install "papilio-redis[dishka]"
```

</div>

## بسته‌های مرتبط

[`papilio-cache`](https://github.com/PapilioAPI/papilio-cache) · [`papilio-taskiq`](https://github.com/PapilioAPI/papilio-taskiq) · [همهٔ بسته‌های Papilio](https://github.com/PapilioAPI/papilio/blob/main/README.fa.md#ابزارهای-اکوسیستم)

## مجوز

کد این پروژه با [مجوز MIT](https://github.com/PapilioAPI/papilio-redis/blob/main/LICENSE) منتشر می‌شود.

---

[معماری](https://github.com/PapilioAPI/papilio-redis/blob/main/ARCHITECTURE.md) · [مشارکت](https://github.com/PapilioAPI/papilio-redis/blob/main/CONTRIBUTING.md) · [امنیت](https://github.com/PapilioAPI/papilio-redis/blob/main/SECURITY.md)

</div>
