"""HLD06: long URLs that look like the ones people shorten (articles, shop pages, campaigns), every one different.
Made up and seeded: the same seed gives the same URLs. Nothing ever fetches them."""
import random

WORDS = ("river pixel maple harbor summit cobalt meadow lantern orbit cedar falcon quartz willow ember canyon "
         "atlas bloom copper delta echo fable garnet haven island jasper kettle lumen marble nectar onyx prairie "
         "quill ridge sable thistle umber violet wander yarrow zephyr birch coral dune fern glade hazel iris juniper").split()
TLDS = ("com", "com", "com", "org", "net", "io", "co.uk", "de", "in", "com.au")
SECTIONS = ("news", "blog", "shop/p", "products", "events", "docs", "stories", "deals", "watch", "recipes")
SOURCES = ("newsletter", "twitter", "facebook", "linkedin", "email", "sms", "partner", "print")


def real_looking_urls(n: int, seed: int) -> list[str]:
    rng = random.Random(seed)
    sites = [f"{rng.choice(('www.', '', 'blog.', 'shop.'))}{rng.choice(WORDS)}{rng.choice(WORDS)}.{rng.choice(TLDS)}"
             for _ in range(2_000)]
    out = []
    for i in range(n):
        slug = "-".join(rng.choices(WORDS, k=rng.randint(2, 6)))
        url = f"https://{rng.choice(sites)}/{rng.choice(SECTIONS)}/{rng.randint(2019, 2026)}/{slug}-{100_000 + i}"
        if rng.random() < 0.6:  # most shared links carry campaign tags
            url += f"?utm_source={rng.choice(SOURCES)}&utm_campaign={rng.choice(WORDS)}-{rng.randint(1, 99)}"
        out.append(url)
    return out
