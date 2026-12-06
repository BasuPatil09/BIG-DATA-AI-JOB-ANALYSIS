from __future__ import annotations

import csv
import sys
import unicodedata
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REF = ROOT / "config" / "reference"


def norm(s: str) -> str:
    s = unicodedata.normalize("NFKD", s.lower())
    return "".join(c for c in s if not unicodedata.combining(c)).replace("ß", "s").replace("ł", "l").replace("ı", "i")


COUNTRIES = """Afghanistan|Albania|Algeria|Andorra|Angola|Argentina|Armenia|Australia|Austria|Azerbaijan|Bahamas|Bahrain|Bangladesh|Barbados|Belarus|Belgium|Belize|Benin|Bermuda|Bhutan|Bolivia|Bosnia and Herzegovina|Botswana|Brazil|Brunei|Bulgaria|Burkina Faso|Burundi|Cambodia|Cameroon|Canada|Cape Verde|Cayman Islands|Chad|Chile|China|Colombia|Costa Rica|Croatia|Cuba|Cyprus|Czech Republic|Denmark|Dominican Republic|Ecuador|Egypt|El Salvador|Estonia|Eswatini|Ethiopia|Fiji|Finland|France|Gabon|Gambia|Germany|Ghana|Gibraltar|Greece|Guam|Guatemala|Guyana|Haiti|Honduras|Hong Kong|Hungary|Iceland|India|Indonesia|Iran|Iraq|Ireland|Isle of Man|Israel|Italy|Ivory Coast|Jamaica|Japan|Jersey|Jordan|Kazakhstan|Kenya|Kosovo|Kuwait|Kyrgyzstan|Laos|Latvia|Lebanon|Lesotho|Liberia|Libya|Liechtenstein|Lithuania|Luxembourg|Macau|Madagascar|Malawi|Malaysia|Maldives|Mali|Malta|Mauritius|Mexico|Moldova|Monaco|Mongolia|Montenegro|Morocco|Mozambique|Myanmar|Namibia|Nepal|Netherlands|New Zealand|Nicaragua|Niger|Nigeria|North Macedonia|Norway|Oman|Pakistan|Palestine|Panama|Papua New Guinea|Paraguay|Peru|Philippines|Poland|Portugal|Puerto Rico|Qatar|Romania|Russia|Rwanda|Saudi Arabia|Senegal|Serbia|Singapore|Slovakia|Slovenia|Somalia|South Africa|South Korea|Spain|Sri Lanka|Sudan|Suriname|Sweden|Switzerland|Taiwan|Tajikistan|Tanzania|Thailand|Togo|Trinidad and Tobago|Tunisia|Turkey|Turkmenistan|Uganda|Ukraine|United Arab Emirates|United Kingdom|United States|Uruguay|Uzbekistan|Venezuela|Vietnam|Yemen|Zambia|Zimbabwe""".split("|")

COUNTRY_ALIASES = {
    "United States": ["usa", "us", "u.s.", "u.s.a.", "u.s.a", "united states of america", "america", "the united states", "the us"],
    "United Kingdom": ["uk", "u.k.", "gb", "great britain", "britain", "england", "scotland", "wales", "northern ireland", "the uk", "the united kingdom"],
    "United Arab Emirates": ["uae", "u.a.e.", "the uae"],
    "South Korea": ["korea", "republic of korea", "korea, republic of"],
    "Czech Republic": ["czechia", "czech"],
    "Netherlands": ["the netherlands", "holland", "nederland"],
    "Germany": ["deutschland"],
    "Spain": ["espana"],
    "Italy": ["italia"],
    "Brazil": ["brasil"],
    "Poland": ["polska"],
    "Turkey": ["turkiye"],
    "Russia": ["russian federation"],
    "Vietnam": ["viet nam"],
    "Hong Kong": ["hong kong sar", "hk"],
    "China": ["prc", "peoples republic of china", "mainland china"],
    "Ireland": ["republic of ireland", "eire"],
    "Ivory Coast": ["cote d'ivoire", "cote divoire"],
    "Myanmar": ["burma"],
    "Philippines": ["the philippines"],
    "Bahamas": ["the bahamas"],
    "Gambia": ["the gambia"],
    "Macau": ["macao"],
    "North Macedonia": ["macedonia"],
    "Cape Verde": ["cabo verde"],
    "Palestine": ["state of palestine", "west bank"],
    "Switzerland": ["schweiz", "suisse", "svizzera"],
    "Austria": ["osterreich"],
    "Sweden": ["sverige"],
}


US_STATES = {
    "alabama": "al", "alaska": "ak", "arizona": "az", "arkansas": "ar", "california": "ca", "colorado": "co",
    "connecticut": "ct", "delaware": "de", "florida": "fl", "georgia": "ga", "hawaii": "hi", "idaho": "id",
    "illinois": "il", "indiana": "in", "iowa": "ia", "kansas": "ks", "kentucky": "ky", "louisiana": "la",
    "maine": "me", "maryland": "md", "massachusetts": "ma", "michigan": "mi", "minnesota": "mn", "mississippi": "ms",
    "missouri": "mo", "montana": "mt", "nebraska": "ne", "nevada": "nv", "new hampshire": "nh", "new jersey": "nj",
    "new mexico": "nm", "new york": "ny", "north carolina": "nc", "north dakota": "nd", "ohio": "oh", "oklahoma": "ok",
    "oregon": "or", "pennsylvania": "pa", "rhode island": "ri", "south carolina": "sc", "south dakota": "sd",
    "tennessee": "tn", "texas": "tx", "utah": "ut", "vermont": "vt", "virginia": "va", "washington": "wa",
    "west virginia": "wv", "wisconsin": "wi", "wyoming": "wy", "district of columbia": "dc",
}
CA_PROVINCES = {
    "alberta": "ab", "british columbia": "bc", "manitoba": "mb", "new brunswick": "nb", "newfoundland and labrador": "nl",
    "nova scotia": "ns", "northwest territories": "nt", "nunavut": "nu", "ontario": "on", "prince edward island": "pe",
    "quebec": "qc", "saskatchewan": "sk", "yukon": "yt",
}
AU_STATES = {"new south wales": "nsw", "queensland": "qld", "tasmania": "tas", "australian capital territory": "act",
             "western australia": None, "south australia": None, "northern territory": None}
IN_STATES = ["maharashtra", "karnataka", "tamil nadu", "telangana", "haryana", "gujarat", "kerala", "west bengal",
             "uttar pradesh", "rajasthan", "madhya pradesh", "andhra pradesh", "punjab", "odisha", "goa", "bihar"]


C: list[tuple[str, str, list[str]]] = []


def add(country: str, *entries) -> None:
    for e in entries:
        if isinstance(e, tuple):
            C.append((e[0], country, list(e[1])))
        else:
            C.append((e, country, []))


add("United States",
    ("New York", ["nyc", "new york city", "new york", "manhattan", "brooklyn", "queens", "long island city"]),
    ("San Francisco", ["sf", "san francisco bay area", "sf bay area", "bay area", "greater san francisco"]),
    "South San Francisco", ("Los Angeles", ["los angeles county"]), "San Jose", "Scotts Valley", "San Carlos", "Orange County", "San Diego", "Seattle", "Bellevue", "Redmond", "Kirkland", "Austin",
    "Boston", "Chicago", "Denver", "Boulder", "Atlanta", "Miami", "Dallas", "Houston",
    ("Washington", ["washington dc", "washington d.c.", "dc", "d.c."]),
    "Portland", "Phoenix", "Philadelphia", "Pittsburgh", "Raleigh", "Durham", "Charlotte", "Minneapolis", "Salt Lake City",
    "Detroit", "Nashville", "Columbus", "Cleveland", "Cincinnati", "Indianapolis", "Kansas City",
    ("St. Louis", ["st louis", "saint louis"]), "Baltimore", "Orlando", "Tampa", "Las Vegas", "Sacramento", "Oakland",
    "Palo Alto", "Mountain View", "Sunnyvale", "Menlo Park", "Santa Clara", "Cupertino", "Redwood City", "Santa Monica",
    "Irvine", "Fremont", "San Mateo", "Berkeley", "Provo", "Boise", "Madison", "Ann Arbor", "Richmond", "Jersey City",
    "Hoboken", "Stamford", "Honolulu", "Anchorage", "Albuquerque", "Tucson", "Oklahoma City", "Louisville", "Memphis",
    "New Orleans", "Buffalo", "Rochester", "Syracuse", "Providence", "Hartford", "New Haven", "Princeton", "Plano",
    "Irving", "Scottsdale", "Tempe", "Santa Barbara", "Lehi", "San Antonio", "Fort Worth", "El Segundo",
    "Burlington", "Wilmington", "Arlington", "Reston", "McLean", "Bethesda", "Alexandria", "Chandler", "Mesa", "Culver City",
    "Pasadena", "Burbank", "Playa Vista", "Foster City", "Emeryville", "San Bruno", "Milpitas", "Los Gatos", "Campbell",
    "Pleasanton", "Walnut Creek", "Bothell", "Sammamish", "Renton", "Tacoma", "Spokane", "Eugene", "Salem", "Bend",
    "Alameda", "Beverly Hills", "Chattanooga", "Olathe", "Oxnard")
add("Canada", "Toronto", "Vancouver", "Montreal", "Ottawa", "Calgary", "Edmonton", "Waterloo", "Kitchener",
    "Mississauga", "Quebec City", "Winnipeg", "Halifax", "Burnaby", "Markham", "Hamilton", "Brampton",
    "Oakville", "Richmond Hill", "Saskatoon", "Regina", "Surrey", "Guelph")
add("United Kingdom", "London", "Manchester", "Birmingham", "Edinburgh", "Glasgow", "Oxford", "Bristol", "Leeds", "Liverpool",
    "Belfast", "Cardiff", "Reading", "Sheffield", "Newcastle", "Nottingham", "Brighton", "Cambridge", "Southampton", "Leicester",
    "Aberdeen", "Milton Keynes", "Bath", "Swansea", "Coventry", "Slough", "Guildford")
add("Ireland", "Dublin", "Cork", "Galway", "Limerick")
add("Germany", "Aachen", "Metzingen", "Riederich", "Berlin", ("Munich", ["munchen"]), "Hamburg", "Frankfurt", ("Cologne", ["koln"]), "Stuttgart", "Dusseldorf",
    "Dresden", "Leipzig", ("Nuremberg", ["nurnberg"]), "Hanover", "Bonn", "Karlsruhe", "Mannheim", "Essen", "Dortmund", "Bremen")
add("France", ("Saint-Denis", ["st-denis"]), "Paris", "Lyon", "Marseille", "Toulouse", "Nice", "Nantes", "Bordeaux", "Lille", "Strasbourg", "Montpellier", "Rennes", "Grenoble")
add("Netherlands", "Amsterdam", "Rotterdam", ("The Hague", ["den haag"]), "Utrecht", "Eindhoven", "Delft", "Groningen")
add("Belgium", ("Brussels", ["bruxelles", "brussel"]), "Antwerp", "Ghent", "Leuven")
add("Spain", "Madrid", "Barcelona", "Valencia", ("Seville", ["sevilla"]), "Malaga", "Bilbao", "Zaragoza", "Palma")
add("Portugal", ("Lisbon", ["lisboa"]), "Porto", "Braga", "Coimbra")
add("Italy", ("Rome", ["roma"]), ("Milan", ["milano"]), ("Turin", ["torino"]), ("Naples", ["napoli"]), "Bologna", ("Florence", ["firenze"]), "Padua", "Genoa")
add("Switzerland", "Zurich", ("Geneva", ["geneve"]), "Basel", "Lausanne", "Bern", "Zug", "Lugano")
add("Austria", ("Vienna", ["wien"]), "Graz", "Linz", "Salzburg", "Innsbruck")
add("Sweden", "Stockholm", ("Gothenburg", ["goteborg"]), "Malmo", "Uppsala", "Lund")
add("Denmark", ("Copenhagen", ["kobenhavn"]), "Aarhus", "Odense")
add("Norway", "Oslo", "Bergen", "Trondheim", "Stavanger")
add("Finland", "Helsinki", "Espoo", "Tampere", "Oulu", "Turku")
add("Poland", "Warsaw", ("Krakow", ["cracow"]), "Wroclaw", "Gdansk", "Poznan", "Lodz", "Katowice")
add("Czech Republic", ("Prague", ["praha"]), "Brno", "Ostrava")
add("Hungary", "Budapest", "Debrecen")
add("Romania", "Bucharest", ("Cluj-Napoca", ["cluj", "cluj napoca"]), "Timisoara", "Iasi", "Brasov")
add("Bulgaria", "Sofia", "Plovdiv", "Varna")
add("Serbia", "Belgrade", "Novi Sad")
add("Croatia", "Zagreb", "Split")
add("Slovenia", "Ljubljana")
add("Slovakia", "Bratislava", "Kosice")
add("Greece", "Athens", "Thessaloniki")
add("Ukraine", ("Kyiv", ["kiev"]), "Lviv", "Kharkiv", "Odesa", "Dnipro")
add("Estonia", "Tallinn", "Tartu")
add("Latvia", "Riga")
add("Lithuania", "Vilnius", "Kaunas")
add("Luxembourg", "Luxembourg City")
add("Iceland", "Reykjavik")
add("Malta", "Valletta")
add("Cyprus", "Nicosia", "Limassol")
add("Turkey", "Istanbul", "Ankara", "Izmir")
add("Georgia", "Tbilisi")
add("Armenia", "Yerevan")
add("Belarus", "Minsk")
add("Russia", "Moscow", ("St. Petersburg", ["saint petersburg", "st petersburg"]))
add("Azerbaijan", "Baku")
add("Israel", ("Raanana", ["ra'anana"]), ("Tel Aviv", ["tel aviv-yafo", "tel-aviv", "tel aviv yafo"]), "Jerusalem", "Haifa", "Herzliya", "Ramat Gan",
    "Petah Tikva", "Rehovot", "Netanya", "Beer Sheva")
add("United Arab Emirates", "Dubai", "Abu Dhabi", "Sharjah")
add("Saudi Arabia", ("King Abdullah Economic City", ["kaec"]), "Riyadh", "Jeddah", "Dammam", "Neom")
add("Qatar", "Doha")
add("Bahrain", "Manama")
add("Kuwait", "Kuwait City")
add("Jordan", "Amman")
add("Lebanon", "Beirut")
add("Egypt", "Cairo", "Giza")
add("Nigeria", "Lagos", "Abuja")
add("Kenya", "Nairobi", "Mombasa")
add("Ghana", "Accra")
add("South Africa", "Cape Town", "Johannesburg", "Pretoria", "Durban")
add("Morocco", "Casablanca", "Rabat")
add("Tunisia", "Tunis")
add("Ethiopia", "Addis Ababa")
add("Rwanda", "Kigali")
add("Uganda", "Kampala")
add("Tanzania", "Dar es Salaam")
add("India", ("Bengaluru", ["bangalore", "bengalore", "bangaluru"]), ("Mumbai", ["bombay", "navi mumbai"]),
    ("Delhi", ["new delhi", "delhi ncr", "ncr", "national capital region"]), ("Gurugram", ["gurgaon"]), "Noida", "Hyderabad",
    "Chennai", "Pune", ("Kolkata", ["calcutta"]), "Ahmedabad", "Jaipur", "Kochi", "Thiruvananthapuram", "Chandigarh", "Indore",
    "Coimbatore", "Lucknow", "Nagpur", "Bhubaneswar", "Mysuru", "Visakhapatnam", "Vadodara", "Surat", "Mohali", "Ghaziabad", "Faridabad")
add("Singapore", "Singapore")
add("Hong Kong", "Hong Kong")
add("China", "Shenzhen", "Shanghai", "Beijing", "Guangzhou", "Hangzhou", "Chengdu", "Nanjing", "Wuhan", "Suzhou", "Xi'an")
add("Taiwan", "Taipei", "Hsinchu", "Taichung", "Kaohsiung")
add("Japan", ("Tokyo", ["tokyo-to"]), "Osaka", "Yokohama", "Kyoto", "Nagoya", "Fukuoka", "Sapporo")
add("South Korea", "Seoul", "Busan", "Pangyo", "Incheon")
add("Thailand", "Bangkok", "Chiang Mai", "Phuket")
add("Vietnam", ("Ho Chi Minh City", ["saigon", "hcmc", "ho chi minh", "hochiminh"]), "Hanoi", "Da Nang")
add("Malaysia", "Kuala Lumpur", "Penang", "Johor Bahru", "Cyberjaya")
add("Indonesia", "Jakarta", "Bandung", "Surabaya", "Bali")
add("Philippines", ("Manila", ["metro manila"]), "Makati", "Cebu", "Taguig", "Quezon City", "Pasig", "Mandaluyong", "Davao")
add("Pakistan", "Karachi", "Lahore", "Islamabad", "Rawalpindi")
add("Bangladesh", "Dhaka", "Chittagong")
add("Sri Lanka", "Colombo")
add("Nepal", "Kathmandu")
add("Cambodia", "Phnom Penh")
add("Myanmar", "Yangon")
add("Kazakhstan", "Almaty", "Astana")
add("Uzbekistan", "Tashkent")
add("Australia", "Sydney", "Melbourne", "Brisbane", "Perth", "Adelaide", "Canberra", "Gold Coast")
add("New Zealand", "Auckland", "Wellington", "Christchurch")
add("Mexico", ("Mexico City", ["cdmx", "ciudad de mexico", "mexico d.f."]), "Guadalajara", "Monterrey", "Queretaro", "Puebla", "Tijuana", "Merida")
add("Brazil", "Sao Paulo", "Rio de Janeiro", "Brasilia", "Belo Horizonte", "Curitiba", "Porto Alegre", "Florianopolis", "Recife", "Campinas")
add("Argentina", "Buenos Aires", "Cordoba", "Rosario", "Mendoza")
add("Chile", "Santiago")
add("Colombia", ("Bogota", ["bogota d.c."]), "Medellin", "Cali", "Barranquilla")
add("Peru", "Lima")
add("Ecuador", "Quito", "Guayaquil")
add("Uruguay", "Montevideo")
add("Costa Rica", "Heredia")
add("Panama", "Panama City")
add("Dominican Republic", "Santo Domingo")
add("El Salvador", "San Salvador")
add("Guatemala", "Guatemala City")
add("Venezuela", "Caracas")
add("Puerto Rico", "San Juan")


ISO2 = {
    "United States": "us", "Canada": "ca", "United Kingdom": "gb", "Ireland": "ie", "Germany": "de", "France": "fr",
    "Netherlands": "nl", "Belgium": "be", "Spain": "es", "Portugal": "pt", "Italy": "it", "Switzerland": "ch",
    "Austria": "at", "Sweden": "se", "Denmark": "dk", "Norway": "no", "Finland": "fi", "Poland": "pl",
    "Czech Republic": "cz", "Hungary": "hu", "Romania": "ro", "Bulgaria": "bg", "Serbia": "rs", "Croatia": "hr",
    "Slovenia": "si", "Slovakia": "sk", "Greece": "gr", "Ukraine": "ua", "Estonia": "ee", "Latvia": "lv",
    "Lithuania": "lt", "Luxembourg": "lu", "Iceland": "is", "Malta": "mt", "Cyprus": "cy", "Turkey": "tr",
    "Georgia": "ge", "Armenia": "am", "Belarus": "by", "Russia": "ru", "Israel": "il", "United Arab Emirates": "ae",
    "Saudi Arabia": "sa", "Qatar": "qa", "Bahrain": "bh", "Kuwait": "kw", "Jordan": "jo", "Lebanon": "lb",
    "Egypt": "eg", "Nigeria": "ng", "Kenya": "ke", "Ghana": "gh", "South Africa": "za", "Morocco": "ma",
    "Tunisia": "tn", "Ethiopia": "et", "Rwanda": "rw", "Uganda": "ug", "Tanzania": "tz", "India": "in",
    "Singapore": "sg", "Hong Kong": "hk", "China": "cn", "Taiwan": "tw", "Japan": "jp", "South Korea": "kr",
    "Thailand": "th", "Vietnam": "vn", "Malaysia": "my", "Indonesia": "id", "Philippines": "ph", "Pakistan": "pk",
    "Bangladesh": "bd", "Sri Lanka": "lk", "Nepal": "np", "Cambodia": "kh", "Myanmar": "mm", "Kazakhstan": "kz",
    "Uzbekistan": "uz", "Australia": "au", "New Zealand": "nz", "Mexico": "mx", "Brazil": "br", "Argentina": "ar",
    "Chile": "cl", "Colombia": "co", "Peru": "pe", "Ecuador": "ec", "Uruguay": "uy", "Costa Rica": "cr",
    "Panama": "pa", "Dominican Republic": "do", "El Salvador": "sv", "Guatemala": "gt", "Venezuela": "ve",
    "Puerto Rico": "pr", "Azerbaijan": "az",
}


REGIONS = {
    "europe": "Europe", "european union": "Europe", "eu": "Europe", "western europe": "Europe", "eastern europe": "Europe",
    "emea": "EMEA", "europe, middle east and africa": "EMEA",
    "north america": "North America", "latam": "Latin America", "latin america": "Latin America", "south america": "South America",
    "apac": "Asia-Pacific", "asia pacific": "Asia-Pacific", "asia-pacific": "Asia-Pacific", "asia": "Asia-Pacific",
    "middle east": "Middle East", "mena": "Middle East", "africa": "Africa", "dach": "Europe", "nordics": "Europe", "benelux": "Europe",
    "global": "Global", "globally": "Global", "worldwide": "Global", "world wide": "Global", "world-wide": "Global",
    "international": "Global", "anywhere in the world": "Global",
    "multiple locations": "Multiple", "multiple": "Multiple", "various locations": "Multiple", "various": "Multiple",
    "distributed": "Multiple", "nationwide": "Multiple", "all locations": "Multiple", "all": "Multiple",
    "americas": "Americas", "amer": "Americas", "north and south america": "Americas",
}


EURUSD = 1.0963
FX_ECB = {
    "EUR": (1.0, "ECB"), "USD": (1.0963, "ECB"), "GBP": (0.8370, "ECB"), "CHF": (0.9183, "ECB"), "JPY": (174.39, "ECB"),
    "PLN": (4.4599, "ECB via Bundesbank"), "SEK": (11.2210, "ECB via Bundesbank"), "CAD": (1.5707, "ECB via Bundesbank"),
    "AUD": (1.6507, "ECB via Bundesbank"), "BRL": (6.4349, "ECB via Bundesbank"), "CNY": (7.3063, "ECB via Bundesbank"),
    "HKD": (8.5970, "ECB via Bundesbank"), "INR": (101.8670, "ECB via Bundesbank"), "CZK": (24.428, "ECB via Bundesbank"),
    "DKK": (7.4744, "ECB via Bundesbank"), "HUF": (369.70, "ECB via Bundesbank"), "RON": (5.3442, "ECB via Bundesbank"),
}
FX_MIRROR = {
    "SGD": 1 / 0.7072, "NZD": 1 / 0.4991, "MYR": 1 / 0.2216, "NOK": 1 / 0.0932, "ZAR": 1 / 0.0520,
    "KRW": 100 / 0.0678, "MXN": 100 / 4.7340, "TRY": 100 / 1.8017,
}
FX_PEGS = {"AED": 3.6725, "SAR": 3.75}
RATE_DATE = "2026-11-24"


def write_csv(path: Path, header: list[str], rows: list[list[str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow(header)
        w.writerows(rows)


def main() -> None:

    cmap: dict[str, str] = {norm(c): c for c in COUNTRIES}
    for country, aliases in COUNTRY_ALIASES.items():
        for a in aliases:
            cmap[norm(a)] = country
    write_csv(REF / "countries.csv", ["alias", "country"], sorted(cmap.items()))


    srows: list[list[str]] = []
    for name, code in US_STATES.items():
        srows += [[name, "United States", "name"], [code, "United States", "code"]]
    for name, code in CA_PROVINCES.items():
        srows += [[name, "Canada", "name"], [code, "Canada", "code"]]
    for name, code in AU_STATES.items():
        srows.append([name, "Australia", "name"])
        if code:
            srows.append([code, "Australia", "code"])
    for name in IN_STATES:
        srows.append([name, "India", "name"])
    seen, uniq = set(), []
    for r in srows:
        if (r[0], r[2]) not in seen:
            seen.add((r[0], r[2]))
            uniq.append(r)
    write_csv(REF / "states.csv", ["alias", "country", "kind"], uniq)


    rows: list[list[str]] = []
    seen_alias: dict[str, tuple[str, str]] = {}
    for canonical, country, aliases in C:
        for a in sorted({norm(canonical), *map(norm, aliases)}):
            if a in seen_alias and seen_alias[a] != (canonical, country):
                print(f"WARNING duplicate city alias '{a}': {seen_alias[a]} vs {(canonical, country)}", file=sys.stderr)
                continue
            seen_alias[a] = (canonical, country)
            rows.append([a, canonical, country])
    write_csv(REF / "cities.csv", ["alias", "city", "country"], sorted(rows))

    write_csv(REF / "regions.csv", ["alias", "region"], sorted(REGIONS.items()))
    write_csv(REF / "iso2.csv", ["country", "iso2"], sorted(ISO2.items()))


    fx_rows: list[list[str]] = []
    for cur, (u, src) in FX_ECB.items():
        fx_rows.append([cur, f"{u:.4f}", f"{EURUSD / u:.6f}", RATE_DATE, f"ECB reference rate ({src})"])
    for cur, u in FX_MIRROR.items():
        fx_rows.append([cur, f"{u:.4f}", f"{EURUSD / u:.6f}", RATE_DATE, "derived from rounded ECB-mirror quote (approx.)"])
    for cur, per_usd in FX_PEGS.items():
        fx_rows.append([cur, f"{per_usd * EURUSD:.4f}", f"{1 / per_usd:.6f}", RATE_DATE, "fixed USD peg"])
    write_csv(ROOT / "config" / "fx_rates_usd.csv", ["currency", "units_per_eur", "usd_per_unit", "rate_date", "source"], sorted(fx_rows))
    print(f"countries={len(cmap)} states={len(uniq)} cities={len(rows)} fx={len(fx_rows)}")


if __name__ == "__main__":
    main()

