"""Which chain a place belongs to, read from its name.

Departments file one chain under many names ("MCDONALD'S #12345", "Mc
Donalds", "McDonald's of Frisco LLC"), and nothing on a permit says which
brand it is. This is a hand-kept list of national and large regional chains,
checked against the names in the database (2026-12-29): a chain is listed
when 60 or more of its places are on file. Names many unrelated places share
(China Wok, New China, Great Wall, Pizza King) are left out on purpose: they
are not one company, and a ranking must not say they are.

Each row: slug, display name, kind, and the start of the name as a pattern
over `name_key` (lower case, apostrophes dropped, '&' as 'and', other marks as
spaces), matched at its start. '~' stands for _TAIL: what may follow a name
other businesses share, for it to be the chain.
"""
import re

RESTAURANT, COFFEE, GROCERY, CONVENIENCE, RETAIL, HOTEL = (
    'restaurant', 'coffee_dessert', 'grocery', 'convenience', 'retail', 'hotel')
KINDS = (RESTAURANT, COFFEE, GROCERY, CONVENIENCE, RETAIL, HOTEL)

# What may follow a short or personal name ("Wendy's", "Arby's") for it to be
# the chain: nothing, a number, or a word chains put after their name.
_TAIL = (r"(?=$| \d| [a-z]?\d| (?:no|num|number|store|unit|str|restaurants?|rest|hamburgers?|old fashioned|"
         r"of|at|in|on|llc|inc|corp|co|ltd|lp|dba|roast beef|fast food|drive|pizza|express|and|properties)\b)")

_ROWS = """
mcdonalds|McDonald's|r|mc ?donalds?~
subway|Subway|r|subway~|subway (?:sandwich|salad)
taco-bell|Taco Bell|r|taco bell
burger-king|Burger King|r|burger king|bk~
wendys|Wendy's|r|wendys~
pizza-hut|Pizza Hut|r|pizza hut
dominos|Domino's|r|dominos?~|dominos? pizza
chipotle|Chipotle|r|chipotle mex|chipotle~
arbys|Arby's|r|arbys~
waffle-house|Waffle House|r|waffle house
jersey-mikes|Jersey Mike's|r|jersey mikes?
panda-express|Panda Express|r|panda express
wingstop|Wingstop|r|wing ?stop~
little-caesars|Little Caesars|r|little caesars?
jack-in-the-box|Jack in the Box|r|jack in (?:the )?box
chick-fil-a|Chick-fil-A|r|chick ?fil ?a|chickfila
jimmy-johns|Jimmy John's|r|jimmy johns?
sonic|Sonic Drive-In|r|sonic drive|sonic~
papa-johns|Papa Johns|r|papa johns?
panera-bread|Panera Bread|r|panera
dairy-queen|Dairy Queen|r|dairy queen|dq~|dq grill
popeyes|Popeyes|r|popeyes?
firehouse-subs|Firehouse Subs|r|firehouse subs?
tropical-smoothie-cafe|Tropical Smoothie Cafe|r|tropical smoothie
ihop|IHOP|r|ihop|international house of pancakes
kfc|KFC|r|kfc|kentucky fried
marcos-pizza|Marco's Pizza|r|marcos? pizza
zaxbys|Zaxbys|r|zaxbys?
dennys|Denny's|r|dennys~
hardees|Hardee's|r|hardees?
whataburger|Whataburger|r|whata ?burger
bojangles|Bojangles|r|bojangles
smoothie-king|Smoothie King|r|smoothie king
carls-jr|Carl's Jr.|r|carls jr
five-guys|Five Guys|r|five guys
buffalo-wild-wings|Buffalo Wild Wings|r|buffalo wild wing
chilis|Chili's|r|chilis~|chilis (?:grill|bar)
first-watch|First Watch|r|first watch
applebees|Applebee's|r|applebees|applebee~
outback-steakhouse|Outback Steakhouse|r|outback steak
texas-roadhouse|Texas Roadhouse|r|texas roadhouse
el-pollo-loco|El Pollo Loco|r|el pollo loco
olive-garden|Olive Garden|r|(?:the )?olive garden
moes|Moe's Southwest Grill|r|moes south
captain-ds|Captain D's|r|captain ds?~|captain ds? seafood
churchs|Church's Texas Chicken|r|churchs? (?:chicken|fried|texas)
longhorn-steakhouse|LongHorn Steakhouse|r|longhorn steak
del-taco|Del Taco|r|del taco
mcalisters-deli|McAlister's Deli|r|mc ?alisters? deli|mc ?alisters~
red-lobster|Red Lobster|r|red lobster
cracker-barrel|Cracker Barrel|r|cracker barrel
raising-canes|Raising Cane's|r|raising canes?
checkers-rallys|Checkers and Rally's|r|checkers~|checkers drive|rallys~
culvers|Culver's|r|culvers~
shake-shack|Shake Shack|r|shake shack
charleys|Charleys Cheesesteaks|r|charleys? (?:philly|grilled|cheese|steak)
chicken-salad-chick|Chicken Salad Chick|r|chicken salad chick
in-n-out|In-N-Out Burger|r|in ?n ?out bur
daves-hot-chicken|Dave's Hot Chicken|r|daves hot chicken
round-table-pizza|Round Table Pizza|r|round table(?: pizza|$| \\d)
jets-pizza|Jet's Pizza|r|jets pizza
cava|CAVA|r|cava~|cava (?:mezze|grill)
steak-n-shake|Steak 'n Shake|r|steak (?:n|and|an) shake
bob-evans|Bob Evans|r|bob evans
qdoba|Qdoba|r|qdoba
mod-pizza|MOD Pizza|r|mod (?:pizza|super)
habit-burger|Habit Burger & Grill|r|(?:the )?habit bur
noodles-and-company|Noodles & Company|r|noodles and co
golden-corral|Golden Corral|r|golden corral
cook-out|Cook Out|r|cook ?out~
chuck-e-cheese|Chuck E. Cheese|r|chuck e
long-john-silvers|Long John Silver's|r|long john silver
wienerschnitzel|Wienerschnitzel|r|wienerschnitzel
freddys|Freddy's Frozen Custard & Steakburgers|r|freddys? (?:frozen|steak)
jacks|Jack's Family Restaurants|r|jacks family|jacks hamb
mountain-mikes|Mountain Mike's Pizza|r|mountain mikes?
hungry-howies|Hungry Howie's|r|hungry howies?
huddle-house|Huddle House|r|huddle house
cicis|Cicis Pizza|r|ci ?cis~|ci ?cis pizza
sweetgreen|Sweetgreen|r|sweet ?green~
krystal|Krystal|r|krystal~
jasons-deli|Jason's Deli|r|jasons deli
braums|Braum's|r|braums?
potbelly|Potbelly|r|potbelly
carrabbas|Carrabba's Italian Grill|r|carrabbas?
white-castle|White Castle|r|white castle
cheesecake-factory|The Cheesecake Factory|r|(?:the )?cheesecake factory
slim-chickens|Slim Chickens|r|slim chickens?
teriyaki-madness|Teriyaki Madness|r|teriyaki madness
ruby-tuesday|Ruby Tuesday|r|ruby tuesday
blaze-pizza|Blaze Pizza|r|blaze pizza
golden-chick|Golden Chick|r|golden chick~
sbarro|Sbarro|r|sbarro
dave-and-busters|Dave & Buster's|r|dave and buster
papa-murphys|Papa Murphy's|r|papa murphys?
bjs-restaurant|BJ's Restaurant & Brewhouse|r|bjs (?:restaurant|brewhouse)
pollo-tropical|Pollo Tropical|r|pollo tropical
bonefish-grill|Bonefish Grill|r|bonefish grill
pollo-campero|Pollo Campero|r|pollo campero
chicken-express|Chicken Express|r|chicken express
taco-johns|Taco John's|r|taco johns?
donatos|Donatos Pizza|r|donatos
mellow-mushroom|Mellow Mushroom|r|mellow mushroom
taco-cabana|Taco Cabana|r|taco cabana
schlotzskys|Schlotzsky's|r|schlotzskys?
taco-bueno|Taco Bueno|r|taco bueno
black-bear-diner|Black Bear Diner|r|black bear diner
sarku-japan|Sarku Japan|r|sarku
eggs-up-grill|Eggs Up Grill|r|eggs up grill
fazolis|Fazoli's|r|fazolis?
taco-time|Taco Time|r|taco ?time~
penn-station|Penn Station East Coast Subs|r|penn station~|penn station (?:east|sub)
dickeys|Dickey's Barbecue Pit|r|dickeys? (?:bar|bbq)
california-pizza-kitchen|California Pizza Kitchen|r|california pizza kitchen
smashburger|Smashburger|r|smash ?burger~
logans-roadhouse|Logan's Roadhouse|r|logans road
torchys-tacos|Torchy's Tacos|r|torchys?
red-robin|Red Robin|r|red robin~|red robin (?:gourmet|burger)
kekes|Keke's Breakfast Cafe|r|kekes? breakfast
original-pancake-house|The Original Pancake House|r|(?:the )?original pancake house
biscuitville|Biscuitville|r|biscuitville
pizza-ranch|Pizza Ranch|r|pizza ranch
flame-broiler|Flame Broiler|r|(?:the )?flame broiler
village-inn|Village Inn|r|village inn~(?! (?:bar|tavern|motel))
capriottis|Capriotti's|r|capriottis?
fuzzys-taco-shop|Fuzzy's Taco Shop|r|fuzzys? taco
skyline-chili|Skyline Chili|r|skyline chili
beef-o-bradys|Beef 'O' Brady's|r|beef o brad
hooters|Hooters|r|hooters
rosatis|Rosati's Pizza|r|rosatis?
corner-bakery|Corner Bakery Cafe|r|corner bakery caf
pf-changs|P.F. Chang's|r|p ?f changs?
yoshinoya|Yoshinoya|r|yoshinoya
tgi-fridays|TGI Fridays|r|tgi ?f|t g i f
perkins|Perkins|r|perkins~|perkins (?:family|bakery)
mission-bbq|Mission BBQ|r|mission bbq
twin-peaks|Twin Peaks|r|twin peaks~(?! (?:pizza|drive))
l-and-l|L&L Hawaiian Barbecue|r|l and l (?:haw|bar|bbq|drive)
chuys|Chuy's|r|chuys~
melting-pot|The Melting Pot|r|(?:the )?melting pot(?! (?:cuisine|cafe|asian))
wayback-burgers|Wayback Burgers|r|wayback bur
another-broken-egg|Another Broken Egg Cafe|r|another broken egg
cheddars|Cheddar's Scratch Kitchen|r|cheddars?~|cheddars? (?:scratch|casual)
rubios|Rubio's|r|rubios~|rubios (?:coastal|fresh)
ruths-chris|Ruth's Chris Steak House|r|ruths? chris
yard-house|Yard House|r|yard house
jollibee|Jollibee|r|jollibee
port-of-subs|Port of Subs|r|port of subs?
cafe-rio|Cafe Rio|r|cafe rio
millers-ale-house|Miller's Ale House|r|millers ale
ono-hawaiian-bbq|Ono Hawaiian BBQ|r|ono haw
tijuana-flats|Tijuana Flats|r|tijuana flats
waba-grill|WaBa Grill|r|waba grill
just-salad|Just Salad|r|just salad
honeybaked-ham|The Honey Baked Ham Company|r|(?:the )?honey ?baked ham
bonchon|Bonchon|r|bonchon
godfathers-pizza|Godfather's Pizza|r|godfathers? pizza
halal-guys|The Halal Guys|r|(?:the )?halal guys
starbucks|Starbucks|c|starbucks?
dunkin|Dunkin'|c|dunkin
dutch-bros|Dutch Bros|c|dutch bro
baskin-robbins|Baskin-Robbins|c|baskin robbins?
cold-stone|Cold Stone Creamery|c|cold ?stone
jamba|Jamba|c|jamba~|jamba juice
scooters-coffee|Scooter's Coffee|c|scooters? coffee
tim-hortons|Tim Hortons|c|tim hortons?
nothing-bundt-cakes|Nothing Bundt Cakes|c|nothing bundt
einstein-bros|Einstein Bros. Bagels|c|einstein br
crumbl|Crumbl|c|crumbl~|crumbl cook
insomnia-cookies|Insomnia Cookies|c|insomnia cook
auntie-annes|Auntie Anne's|c|auntie annes?
wetzels-pretzels|Wetzel's Pretzels|c|wetzels?
7-brew|7 Brew Coffee|c|7 brew|seven brew
paris-baguette|Paris Baguette|c|paris baguette
kung-fu-tea|Kung Fu Tea|c|kung fu tea
biggby|Biggby Coffee|c|biggby
playa-bowls|Playa Bowls|c|playa bowl
menchies|Menchie's Frozen Yogurt|c|menchies?
krispy-kreme|Krispy Kreme|c|krispy kreme
shipley|Shipley Do-Nuts|c|shipleys? do ?n|shipley donut
cinnabon|Cinnabon|c|cinnabon
nekter|Nekter Juice Bar|c|nekter
ritas|Rita's Italian Ice|c|ritas (?:italian|water|ice)
coffee-bean|The Coffee Bean & Tea Leaf|c|(?:the )?coffee bean and
black-rock-coffee|Black Rock Coffee Bar|c|black rock coffee
peets|Peet's Coffee|c|peets?~|peets? coffee
gong-cha|Gong Cha|c|gong ?cha
marble-slab|Marble Slab Creamery|c|marble slab
andys-frozen-custard|Andy's Frozen Custard|c|andys frozen
ben-and-jerrys|Ben & Jerry's|c|ben and jerr
caribou-coffee|Caribou Coffee|c|caribou coffee
great-american-cookies|Great American Cookies|c|great american cook
bahama-bucks|Bahama Buck's|c|bahama bucks?
human-bean|The Human Bean|c|(?:the )?human bean
duck-donuts|Duck Donuts|c|duck donut
swig|Swig|c|swig~(?! and swine)|savory swig
brusters|Bruster's Real Ice Cream|c|brusters?
walmart|Walmart|g|wal ?mart
kroger|Kroger|g|kroger
publix|Publix|g|publix
safeway|Safeway|g|safeway
food-lion|Food Lion|g|food lion
aldi|ALDI|g|aldi~|aldi food
sams-club|Sam's Club|g|sams club
costco|Costco|g|costco
harris-teeter|Harris Teeter|g|harris teeter
sprouts|Sprouts Farmers Market|g|sprouts farm
trader-joes|Trader Joe's|g|trader joes?
albertsons|Albertsons|g|albertsons?
piggly-wiggly|Piggly Wiggly|g|piggly
whole-foods|Whole Foods Market|g|whole foods
ingles|Ingles Markets|g|ingles~|ingles market
meijer|Meijer|g|meijer
save-a-lot|Save A Lot|g|save a ?lot
giant-eagle|Giant Eagle|g|giant eagle
smart-and-final|Smart & Final|g|smart (?:and|n) final
heb|H-E-B|g|h ?e ?b~|h ?e ?b food
fresh-market|The Fresh Market|g|(?:the )?fresh market~
hy-vee|Hy-Vee|g|hy ?vee
tom-thumb|Tom Thumb|g|tom thumb~|tom thumb (?:food|pharm|deli)
vons|Vons|g|vons~|vons market
ralphs|Ralphs|g|ralphs (?:market|grocer)|ralphs \\d
7-eleven|7-Eleven|v|(?:7|seven) ?eleven|7 11~
circle-k|Circle K|v|circle k
speedway|Speedway|v|speedway~
sheetz|Sheetz|v|sheetz
wawa|Wawa|v|wawa~|wawa food
quiktrip|QuikTrip|v|quik ?trip
caseys|Casey's|v|caseys~(?! (?:restaurant|pub|bar|tavern|grill))|caseys general
maverik|Maverik|v|maverik
loves|Love's Travel Stops|v|loves (?:travel|country)
pilot-flying-j|Pilot Flying J|v|pilot travel|flying j(?![a-z])|pilot \\d
murphy-usa|Murphy USA|v|murphy (?:usa|express|oil)
racetrac|RaceTrac|v|race ?trac
royal-farms|Royal Farms|v|royal farms?
turkey-hill|Turkey Hill|v|turkey hill
kwik-trip|Kwik Trip and Kwik Star|v|kwik (?:trip|star)
dollar-general|Dollar General|t|dollar general|dg market
dollar-tree|Dollar Tree|t|dollar tree
family-dollar|Family Dollar|t|family dollar
target|Target|t|target~|target t ?\\d|target store
cvs|CVS|t|cvs
walgreens|Walgreens|t|walgreens?
holiday-inn|Holiday Inn|h|holiday inn
hampton-inn|Hampton Inn|h|hampton inn
hilton-garden-inn|Hilton Garden Inn|h|hilton garden
courtyard|Courtyard by Marriott|h|courtyard (?:by )?marriott
comfort-inn|Comfort Inn|h|comfort (?:inn|suites)
la-quinta|La Quinta|h|la quinta (?:inn|and|by|breakfast)|la quinta~(?! pizza)
fairfield-inn|Fairfield Inn|h|fairfield inn
residence-inn|Residence Inn|h|residence inn
"""
_KIND = {'r': RESTAURANT, 'c': COFFEE, 'g': GROCERY, 'v': CONVENIENCE, 't': RETAIL, 'h': HOTEL}

CHAINS = {}        # slug -> (display name, kind)
_PATTERNS = []     # (slug, regex)
for _line in _ROWS.strip().splitlines():
    _slug, _name, _k, _pats = _line.split('|', 3)
    CHAINS[_slug] = (_name, _KIND[_k])
    # '|' also splits the alternatives; one inside (?:...) stays whole
    _alts = re.split(r'\|(?![^(]*\))', _pats)
    _rx = '|'.join(a.replace('~', _TAIL) if '~' in a else a + (r'\b' if a[-1] == 's' else '') for a in _alts)
    _PATTERNS.append((_slug, re.compile(f'(?:the )?(?:{_rx})')))

# Kitchens that serve no customer, and rows that are paperwork.
_NOT_A_STORE = re.compile(r'\b(?:montessori|school|corporate|corp cafe\w*|headquarters|hq|distribution|warehouse|'
                          r'break ?room|remote storage|test kitchen|tax dept|shipping office|drivers room|support center|'
                          r'change of ownership|missing application|refrigeration leak|foundation)\b')


def name_key(name):
    s = str(name or '').lower()
    s = re.sub(r"['’‘`´]", '', s).replace('&', ' and ').replace('é', 'e').replace('+', ' and ')
    return ' '.join(re.sub(r'[^a-z0-9]+', ' ', s).split())


# A caterer's or operator's name before the brand is rare; a brand after a
# number is common on some lists ("0123 Subway").
_LEAD_NO = re.compile(r'^(?:\d{3,}|store) (?=[a-z])')


def chain_of(name):
    """The slug of the chain `name` belongs to, else None."""
    key = name_key(name)
    if not key or _NOT_A_STORE.search(key):
        return None
    for k in {key, _LEAD_NO.sub('', key)}:
        for slug, rx in _PATTERNS:
            if rx.match(k):
                return slug
    return None
