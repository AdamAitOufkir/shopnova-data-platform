"""Download public catalog photography locally; no external image calls at runtime."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.request import Request, urlopen

PHOTOS = {
 'headphones':'photo-1505740420928-5e560c06d30e',
 'backpack':'photo-1553062407-98eeb64c6a62',
 'sneakers':'photo-1542291026-7eec264c27ff',
 'speaker':'photo-1608043152269-423dbba4e7e1',
 'mug':'photo-1514228742587-6b1558fcca3d',
 'bottle':'photo-1602143407151-7111542de6e8',
 'tee':'photo-1521572163474-6864f9cf17ab',
 'cushion':'photo-1584100936595-c0654b55a2e2',
 'watch':'photo-1524805444758-089113d48a6d',
 'coffee':'photo-1544787219-7f47ccb76574',
 'camera':'photo-1516035069371-29a1b244cc32',
 'bag':'photo-1548036328-c9fa89d128fa',
 'sunglasses':'photo-1511499767150-a48a237f0083',
 'yoga':'photo-1544367567-0f2fcb009e0b',
 'sweater':'photo-1434389677669-e08b4cac3105',
 'lamp':'photo-1507473885765-e6ed057f782c',
 'tote':'photo-1590874103328-eac38a683ce7',
 'keyboard':'photo-1587829741301-dc798b83add3',
 'skincare':'photo-1608248543803-ba4f8c70ae0b',
 'candle':'photo-1603006905003-be475563bc59',
 'home':'photo-1600210492486-724fe5c67fb0',
 'clothing':'photo-1445205170230-053b83016050',
}


def download(item):
    name, photo = item
    path = Path(__file__).resolve().parent.parent/'shopnova'/'static'/'images'/f'{name}.jpg'
    path.parent.mkdir(parents=True,exist_ok=True)
    if path.exists():
        return name,'cached'
    url = f'https://images.unsplash.com/{photo}?auto=format&fit=crop&w=1000&q=85'
    try:
        with urlopen(Request(url,headers={'User-Agent':'ShopNova asset preparation'}),timeout=25) as response:
            content=response.read()
            if not response.headers.get('Content-Type','').startswith('image/'):
                raise ValueError('Expected image')
        path.write_bytes(content)
        return name,len(content)
    except Exception as exc:
        return name,f'FAILED: {exc}'


if __name__=='__main__':
    with ThreadPoolExecutor(max_workers=8) as executor:
        for result in executor.map(download,PHOTOS.items()):
            print(*result,flush=True)
    icon_dir = Path(__file__).resolve().parent.parent/'shopnova'/'static'/'icons'
    icon_dir.mkdir(exist_ok=True)
    for icon in ['search','shopping-bag','package','arrow-right','arrow-left','chevron-right','truck','shield-check','plus','minus','x','check']:
        path=icon_dir/f'{icon}.svg'
        if not path.exists():
            with urlopen(f'https://cdn.jsdelivr.net/npm/@tabler/icons@3.31.0/icons/outline/{icon}.svg',timeout=15) as response:
                path.write_bytes(response.read())
