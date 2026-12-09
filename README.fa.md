<div align="center" dir="rtl">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.webp">
    <img src="assets/logo-light.webp" width="540" alt="Papilio Redis">
  </picture>
  <h1>Papilio Redis</h1>
  <p>ابزارهای پایهٔ تایپ‌دار و async برای Redis و Valkey در برنامه‌های ماژولار پایتون</p>
  <p>بر پایهٔ فرمان‌های مشترک <a href="https://redis.io/">Redis</a> و <a href="https://valkey.io/">Valkey</a></p>
  <p>
    <a href="CHANGELOG.md"><img alt="نسخهٔ مخزن 0.1.0" src="https://img.shields.io/badge/version-0.1.0-DA3442"></a>
    <a href="https://pypi.org/project/papilio-redis/"><img alt="نسخهٔ منتشرشده در PyPI" src="https://img.shields.io/pypi/v/papilio-redis?color=DA3442"></a>
    <a href="https://t.me/papilio_framework"><img alt="کانال تلگرام Papilio" src="https://img.shields.io/badge/Telegram-Papilio-26A5E4?logo=telegram&amp;logoColor=white"></a>
    <a href="https://pypi.org/project/papilio-redis/"><img alt="پایتون 3.11–3.14" src="https://img.shields.io/badge/Python-3.11%E2%80%933.14-3776AB?logo=python&amp;logoColor=white"></a>
    <a href="LICENSE"><img alt="مجوز MIT" src="https://img.shields.io/badge/license-MIT-7C3AED"></a>
  </p>
  <p>
    <a href="docs/README.md">مستندات</a> ·
    <a href="https://github.com/amupouya/papilio-redis/releases">انتشارها</a> ·
    <a href="CHANGELOG.md">تغییرات</a> ·
    <a href="CONTRIBUTING.md">مشارکت</a> ·
    <a href="https://github.com/amupouya/papilio-redis/actions/workflows/ci.yml">CI</a> ·
    <a href="README.md">English</a>
  </p>
</div>

Papilio Redis یک کلاینت async تایپ‌دار برای Redis و Valkey ارائه می‌دهد. مدیریت pool، فرمان خام، اسکریپت Lua و تزریق اختیاری Dishka از همین کلاینت در دسترس‌اند. [راهنمای کلاینت](docs/client.md)

[راهنمای Storeهای تایپ‌دار](docs/store.md) مدل‌های `slots` و کار با ساختارهای بومی Redis و Valkey را نشان می‌دهد.

```bash
pip install papilio-redis
```

```python
from papilio_redis import Client


async def read_name(url: str) -> str | None:
    async with Client.from_url(url, decode_responses=True) as db:
        await db.set("catalog:name", "Keyboard", px=30_000)
        return await db.get("catalog:name")
```

## اجرای تست سازگاری

وابستگی‌های تست را نصب کنید و تست را روی یک نمونهٔ موقت Redis یا Valkey اجرا کنید.

```bash
python -m pip install --group live '.[dishka,models]'
PAPILIO_TEST_REDIS_URL=redis://127.0.0.1:6379/0 python -m pytest
```

تست، دادهٔ باینری، نوشتن شرطی با زمان انقضا و اجرای اسکریپت اتمیک با ساعت سرور را بررسی می‌کند. [راهنمای مشارکت](CONTRIBUTING.md)

## خانوادهٔ Papilio

Papilio Redis قرار است عملیات مشترک ذخیره‌سازی را برای کش در
[Papilio Tools](https://github.com/amupouya/papilio-tools) و محدودیت نرخ در
[Papilio API](https://github.com/amupouya/papilio-api) فراهم کند.
[کانال Papilio Framework](https://t.me/papilio_framework)

## مجوز

[MIT](LICENSE)
