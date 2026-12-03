#!/usr/bin/env python3
"""Open Food Facts -> out/foods.jsonl: the changed copy of Open Food Facts in MacroMogger.

    pip install duckdb==1.4.5           # needs curl and about 15 GB of disk, 8 GB of RAM
    python build_off.py                 # download the dump if missing, then build
    python build_off.py --refresh       # download the dump again, then build
    python build_off.py --no-download   # build from raw/off/food.parquet

The code is under the MIT licence (LICENSE). The Open Food Facts data it downloads and
the file it writes are under the ODbL 1.0 (https://opendatacommons.org/licenses/odbl/1-0/),
(c) Open Food Facts contributors, https://world.openfoodfacts.org. Foods that app users
create are not part of it.

What it changes: picks the fields the app uses, drops obsolete products and products
without a name, kcal or valid barcode (GS1 check digit), empties micronutrients above
their cap (MICRO_CAPS), scores protein quality by category or name (RULES_CSV), drops
implausible products (PLAUSIBILITY) and rounds the numbers. out/build_report.json counts
what was kept and dropped.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import re
import shutil
import subprocess
import sys
import time

from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent
RAW = ROOT / "raw"
OUT = ROOT / "out"

RULES_CSV = r"""score,source,off_tags,pattern,other_words,note
0,animal,en:gelatins|en:gelatin|en:collagen-supplements,\bgelatin|\bcollagen,gelatine|kollagen|gélatine|collagène,lacks tryptophan; incomplete protein
100,animal,en:whey-proteins|en:whey-protein-powders|en:casein-proteins|en:protein-powders,\bwhey\b|\bcasein,molkenprotein|kasein|lactosérum|caséine,PDCAAS 1.0; vegan powders get no score (see README)
91,plant,en:tofu|en:tempeh|en:soy-milks|en:soy-drinks|en:soy-yogurts|en:soy-based-yogurts|en:soy-protein|en:soybeans|en:edamame,\bsoy|\bsoja|\btofu|\btempeh|\bedamame,soja|tofu,soy PDCAAS ~0.91
82,plant,en:pea-proteins|en:pea-protein,pea protein,erbsenprotein|protéine de pois,pea protein isolate PDCAAS ~0.82
25,plant,en:seitan|en:wheat-gluten,\bseitan|wheat gluten|vital gluten,seitan|weizengluten,wheat gluten PDCAAS ~0.25
50,plant,en:plant-based-milk-alternatives|en:almond-milks|en:oat-milks|en:rice-milks|en:coconut-milks|en:almond-based-drinks|en:nut-based-drinks|en:plant-based-yogurt-alternatives|en:plant-based-cheese-alternatives|en:dairy-substitutes|en:plant-based-beverages,(almond|oat|rice|coconut|cashew|hazelnut|nut|plant|vegan)[ -]?(milk|drink|yog|cheese|cream),haferdrink|mandeldrink|reisdrink|kokosmilch|boisson végétale|lait de coco|boisson à l'avoine,plant milks/yogurts; checked before dairy
80,plant,en:meat-analogues|en:meat-alternatives|en:plant-based-meat-alternatives,meat substitute|meat analogue|veggie burger|plant-based burger,fleischersatz|veggie-|végétarien|vegetarisch,mostly soy/pea blends
100,animal,en:dairies|en:milks|en:yogurts|en:cheeses|en:fermented-milk-products|en:quark|en:cottage-cheeses|en:skyr|en:kefir|en:dairy-desserts|en:milk-powders|en:cow-cheeses|en:milks-liquid-and-powder|en:dairy-drinks|en:fermented-dairy-desserts|en:goat-cheeses|en:sheep-cheeses,\bmilk|\byogh?urt|\bcheese|\bquark|\bdairy|\bkefir|\bskyr|\bcurd|\bcottage|\bbuttermilk|\bcream\b|\bmozzarella|\bparmesan|\bfeta\b|\bgouda|\bcheddar|\bricotta,milch|käse|joghurt|jogurt|quark|sahne|lait|fromage|yaourt|crème|emmental|camembert|brie,milk PDCAAS 1.0
100,animal,en:eggs|en:chicken-eggs|en:egg-products,\beggs?\b|\begg yolk|\begg white,eier|œuf|oeuf,egg PDCAAS 1.0
95,animal,en:poultries|en:chickens|en:turkeys|en:poultry-meats|en:chicken-breasts|en:chicken-and-its-products|en:turkey-and-its-products|en:poultry-and-its-products,\bpoultry|\bchicken|\bturkey|\bduck|\bgoose|\bhen\b,hähnchen|hühn|huhn|pute|truthahn|geflügel|entenbrust|poulet|volaille|dinde|canard,poultry ~0.95
95,animal,en:fishes|en:seafood|en:fish-and-seafood|en:fishes-and-their-products|en:canned-fishes|en:smoked-fishes|en:tunas|en:salmons|en:shrimps|en:crustaceans|en:mollusc|en:fatty-fishes|en:fish-fillets|en:lean-fishes,\bfish|\bsalmon|\btuna|\bseafood|\bshrimp|\bprawn|\bcrustacean|\bmollus|\bcod\b|\bherring|\bmackerel|\bsardine|\btrout|\bmussel|\boyster|\bsquid,fisch|lachs|thunfisch|hering|forelle|garnele|makrele|poisson|saumon|thon|crevette|sardine|cabillaud,fish ~0.95
92,animal,en:meats|en:beef|en:pork|en:veal|en:lamb|en:meat-based-products|en:prepared-meats|en:sausages|en:hams|en:bacon|en:cured-meats|en:salamis|en:cold-cuts|en:meats-and-their-products|en:pork-and-its-products|en:beef-and-its-products|en:prepared-pork-meats|en:cured-sausages|en:white-hams|en:meat-preparations,\bmeat|\bbeef|\bpork|\bveal|\blamb\b|\bmutton|\bsausage|\bham\b|\bbacon|\bsalami|\bvenison|\bgame\b|\boffal|\bliver\b|\bjerky|\bchorizo,fleisch|rind|schwein|wurst|schinken|salami|speck|kalb|lamm|viande|boeuf|bœuf|porc|jambon|saucisse|saucisson|lardons|veau|agneau,meat PDCAAS ~0.92
70,plant,en:legumes|en:pulses|en:beans|en:lentils|en:chickpeas|en:dried-peas|en:legumes-and-their-products|en:hummus|en:legume-seeds|en:canned-legumes|en:common-beans,\blegume|\bpulse|\bbeans?\b|\blentil|\bchickpea|\bpeas?\b|\bhummus|\bfalafel,bohnen|linsen|kichererbsen|erbsen|haricot|lentille|pois chiche|houmous,pulses PDCAAS 0.6-0.8
75,plant,en:quinoa|en:buckwheat|en:amaranth,\bquinoa|\bbuckwheat|\bamaranth,quinoa|buchweizen|amarant|sarrasin,pseudocereals ~0.75
57,plant,en:oat-flakes|en:oats|en:oatmeals|en:porridges|en:oat-based-drinks,\boats?\b|\boatmeal|\bporridge,haferflocken|hafer|avoine,oats PDCAAS ~0.57
55,plant,en:rices|en:rice-based-drinks,\brice\b,milchreis|reiswaffel|basmati|risotto|riz\b,rice PDCAAS ~0.55
45,plant,en:breads|en:pastas|en:flours|en:wheat-flours|en:noodles|en:couscous|en:bulgur|en:semolinas|en:wheat|en:crackers|en:rusks|en:biscuits-and-cakes|en:biscuits|en:cakes|en:pastries|en:viennoiseries|en:pizzas|en:pastas-and-dumplings|en:dry-pastas|en:stuffed-pastas|en:biscuits-and-crackers|en:sweet-pastries-and-pies,\bbread|\bpasta|\bflour|\bnoodle|\bcouscous|\bbulgur|\bsemolina|\bwheat|\bspaghetti|\bmacaroni|\bcracker|\brusk|\bbagel|\btoast|\bbiscuit|\bcookie|\bcake|\bpastr|\bdough|\bcroissant|\bmuffin|\bwaffle|\bpancake|\bpretzel|\bpizza|\bbun\b|\broll\b,brot|brötchen|nudeln|mehl|weizen|keks|kuchen|gebäck|zwieback|pain|pâtes|farine|blé|biscuit|gâteau|brioche|spaghetti|penne|fusilli,wheat PDCAAS ~0.45
40,plant,en:corn|en:maize|en:polenta|en:popcorn|en:corn-flakes,\bcorn\b|\bmaize|\bpolenta|\bpopcorn|\btortilla,mais|maïs,maize PDCAAS ~0.4
50,plant,en:breakfast-cereals|en:cereals-and-their-products|en:cereal-grains|en:mueslis|en:barley|en:ryes|en:millet|en:cereals-and-potatoes,\bcereal|\bgrain|\bmuesli|\bmüsli|\bbarley|\brye\b|\bmillet|\bspelt|\bgranola,müsli|getreide|dinkel|roggen|gerste|hirse|céréales|seigle|épeautre,mixed cereals ~0.5
50,plant,en:nuts|en:peanuts|en:almonds|en:hazelnuts|en:walnuts|en:cashew-nuts|en:pistachios|en:nut-butters|en:peanut-butters|en:nuts-and-their-products|en:oilseed-purees,\bnuts?\b|\bpeanut|\balmond|\bhazelnut|\bwalnut|\bcashew|\bpistachio|\bpecan|\bmacadamia,nüsse|nuss|erdnuss|mandel|cashew|pistazie|noix|cacahuète|amande|noisette|pistache,nuts 0.4-0.55
55,plant,en:seeds|en:sunflower-seeds|en:pumpkin-seeds|en:chia-seeds|en:flax-seeds|en:hemp-seeds|en:sesame-seeds,\bseeds?\b|\bsesame|\bchia\b|\bflax|\blinseed|\bhemp|\btahini,samen|kerne|sesam|leinsamen|graines|sésame|lin\b,seeds 0.5-0.65
70,plant,en:potatoes|en:potato-products|en:fries|en:potatoes-and-their-products|en:potato-crisps|en:chips-and-fries|en:crisps|en:salty-snacks-made-from-potato,\bpotato|\bfries\b|\bcrisps\b|\bchips\b,kartoffel|pommes|chips|pomme de terre|frites,potato ~0.7
55,plant,en:vegetables|en:vegetables-based-foods|en:fresh-vegetables|en:mushrooms|en:canned-vegetables|en:frozen-vegetables,\bvegetable|\bmushroom|\bspinach|\bbroccoli|\bcabbage|\bcarrot|\btomato|\bsalad\b|\blettuce,gemüse|spinat|brokkoli|pilz|légume|épinard|champignon,vegetables ~0.5-0.6
45,plant,en:fruits|en:fruits-based-foods|en:fresh-fruits|en:dried-fruits,\bfruit|\bapple|\bbanana|\bberr|\borange\b|\bgrape|\bpear\b|\bpeach|\bplum,obst|frucht|früchte|apfel|banane|fruit|pomme\b,fruits ~0.45
"""


# Macro nutrients, per 100 g / 100 ml.
MACROS = [
    "kcal",
    "protein_g",
    "carbs_g",
    "sugar_g",
    "fat_g",
    "sat_fat_g",
    "fiber_g",
    "salt_g",
]


# Micronutrients, per 100 g / 100 ml. The suffix is the unit.
MICROS = [
    "vitamin_a_ug",  # retinol activity equivalents (RAE)
    "vitamin_b1_mg",
    "vitamin_b2_mg",
    "vitamin_b3_mg",  # niacin
    "vitamin_b6_mg",
    "vitamin_b9_ug",  # folate
    "vitamin_b12_ug",
    "vitamin_c_mg",
    "vitamin_d_ug",
    "vitamin_e_mg",
    "vitamin_k_ug",
    "calcium_mg",
    "iron_mg",
    "magnesium_mg",
    "potassium_mg",
    "sodium_mg",
    "zinc_mg",
    "phosphorus_mg",
    "iodine_ug",
    "cholesterol_mg",
]


NUTRIENTS = MACROS + MICROS


# Output columns, in order. Same for generics and products.
COLUMNS = (
    ["id", "source", "is_generic", "barcode", "name", "lang", "names", "synonyms", "brand",
     "serving_g", "serving_label", "package_amount", "package_unit", "unit"]
    + NUTRIENTS
    + ["protein_quality", "protein_quality_method", "protein_source",
       "allergens", "traces", "diet", "countries", "portions"]
)


WORK = ["alcohol_g", "polyols_g"]  # used for checks, not written


# Why a food is dropped as implausible. First matching reason wins. drop_reason below
# applies the same rules to one record at a time; keep the two in step.
PLAUSIBILITY = f"""
CASE
  WHEN kcal < 0 OR kcal > 905 THEN 'kcal_out_of_range'
  WHEN {' OR '.join(f'{k} < 0 OR {k} > 100' for k in MACROS if k != 'kcal')} THEN 'macro_out_of_range'
  WHEN coalesce(protein_g, 0) + coalesce(carbs_g, 0) + coalesce(fat_g, 0) > 105 THEN 'macros_sum_over_100g'
  WHEN sugar_g > carbs_g + 1 THEN 'sugar_over_carbs'
  WHEN sat_fat_g > fat_g + 1 THEN 'sat_fat_over_fat'
  -- EU labels give carbs without fiber, US labels with fiber: accept either reading
  WHEN protein_g IS NOT NULL AND carbs_g IS NOT NULL AND fat_g IS NOT NULL
   AND abs(kcal - calc_kcal) > greatest(40, 0.4 * greatest(kcal, calc_kcal))
   AND abs(kcal - calc_kcal_us) > greatest(40, 0.4 * greatest(kcal, calc_kcal_us)) THEN 'kcal_vs_macros'
END
"""


# Upper limits per 100 g. A micronutrient above its cap is a data error and is set to
# null (the food itself is kept). Caps are generous: liver, seaweed, fortified powders.
MICRO_CAPS = {
    "vitamin_a_ug": 35000,
    "vitamin_b1_mg": 50,
    "vitamin_b2_mg": 50,
    "vitamin_b3_mg": 200,
    "vitamin_b6_mg": 50,
    "vitamin_b9_ug": 10000,
    "vitamin_b12_ug": 2000,
    "vitamin_c_mg": 5000,
    "vitamin_d_ug": 400,
    "vitamin_e_mg": 300,
    "vitamin_k_ug": 3000,
    "calcium_mg": 4000,
    "iron_mg": 200,
    "magnesium_mg": 2000,
    "potassium_mg": 12000,
    "sodium_mg": 40000,
    "zinc_mg": 150,
    "phosphorus_mg": 4000,
    "iodine_ug": 500000,
    "cholesterol_mg": 3500,
}


# Our field -> (OFF nutrient name, factor). OFF stores *_100g values in grams
# (energy in kcal/kJ), so mg fields get x1000 and µg fields x1,000,000.
OFF_NUTRIENTS = {
    "protein_g": ("proteins", 1),
    "carbs_g": ("carbohydrates", 1),
    "sugar_g": ("sugars", 1),
    "fat_g": ("fat", 1),
    "sat_fat_g": ("saturated-fat", 1),
    "fiber_g": ("fiber", 1),
    "salt_g": ("salt", 1),
    "vitamin_a_ug": ("vitamin-a", 1e6),
    "vitamin_b1_mg": ("vitamin-b1", 1e3),
    "vitamin_b2_mg": ("vitamin-b2", 1e3),
    "vitamin_b3_mg": ("vitamin-pp", 1e3),
    "vitamin_b6_mg": ("vitamin-b6", 1e3),
    "vitamin_b9_ug": ("vitamin-b9", 1e6),
    "vitamin_b12_ug": ("vitamin-b12", 1e6),
    "vitamin_c_mg": ("vitamin-c", 1e3),
    "vitamin_d_ug": ("vitamin-d", 1e6),
    "vitamin_e_mg": ("vitamin-e", 1e3),
    "vitamin_k_ug": ("vitamin-k", 1e6),
    "calcium_mg": ("calcium", 1e3),
    "iron_mg": ("iron", 1e3),
    "magnesium_mg": ("magnesium", 1e3),
    "potassium_mg": ("potassium", 1e3),
    "sodium_mg": ("sodium", 1e3),
    "zinc_mg": ("zinc", 1e3),
    "phosphorus_mg": ("phosphorus", 1e3),
    "iodine_ug": ("iodine", 1e6),
    "cholesterol_mg": ("cholesterol", 1e3),
}


# Labels we keep as diet info: OFF label tag -> our value.
DIET_LABELS = {
    "en:vegan": "vegan",
    "en:vegetarian": "vegetarian",
    "en:organic": "organic",
    "en:eu-organic": "organic",
    "en:no-gluten": "gluten-free",
    "en:gluten-free": "gluten-free",
    "en:no-lactose": "lactose-free",
    "en:lactose-free": "lactose-free",
    "en:halal": "halal",
    "en:kosher": "kosher",
}


# A name with one of these words is plant-based: animal rules are ignored for it
# ("vegan cheese", "dairy-free yogurt", "pflanzlicher Aufstrich").
VEGAN_HINT = r"vegan|dairy[- ]free|plant[- ]based|pflanzlich|v[ée]g[ée]tal|milchfrei|sans lait|meat[- ]free|fleischlos"


def load_rules() -> list[dict]:
    rules = []
    with io.StringIO(RULES_CSV, newline="") as f:
        for i, r in enumerate(csv.DictReader(f)):
            # `pattern`: English regex with word boundaries. `other_words`: German/French
            # words matched anywhere in the name, so compounds like "Bergkäse" match too.
            # Both are regex syntax; keep them simple (RE2 subset: no lookarounds).
            words = "|".join(w.strip() for w in r["other_words"].split("|") if w.strip())
            combined = "|".join(p for p in (r["pattern"], words) if p)
            rules.append(
                {
                    "order": i,
                    "score": int(r["score"]),
                    "source": r["source"],
                    "off_tags": [t for t in r["off_tags"].split("|") if t],
                    "regex": combined,
                    "pattern": re.compile(combined, re.I) if combined else None,
                }
            )
    return rules


def name_match_sql(rules: list[dict], col: str) -> tuple[str, str]:
    """SQL expressions for the first matching animal rule score and plant rule score.

    Combine them like match_text: both -> 'mixed' with the mean score.
    """

    def first_hit(source: str) -> str:
        whens = " ".join(
            f"WHEN regexp_matches({col}, '{r['regex'].replace(chr(39), chr(39) * 2)}', 'i') THEN {r['score']}"
            for r in rules
            if r["source"] == source and r["regex"]
        )
        return f"(CASE {whens} END)"

    animal = f"(CASE WHEN regexp_matches({col}, '{VEGAN_HINT}', 'i') THEN NULL ELSE {first_hit('animal')} END)"
    return animal, first_hit("plant")


def off_rules_table(rules: list[dict]) -> list[tuple]:
    """(off_tag, score, source, rule_order) rows for the DuckDB join on products."""
    rows = []
    for r in rules:
        for tag in r["off_tags"]:
            rows.append((tag, r["score"], r["source"], r["order"]))
    return rows


PARQUET = RAW / "off" / "food.parquet"


def _gtin_sql(col: str) -> str:
    """SQL expression: true when `col` is an 8/12/13/14 digit GTIN with a valid check digit."""
    # Weight 3 for odd positions counted from the right, excluding the check digit.
    return f"""(
        regexp_full_match({col}, '[0-9]{{8}}|[0-9]{{12,14}}')
        AND (10 - (list_sum(list_transform(
                range(1, length({col})),
                i -> CAST(substr({col}, length({col}) - i, 1) AS INTEGER)
                     * CASE WHEN i % 2 = 1 THEN 3 ELSE 1 END
             )) % 10)) % 10
            = CAST(right({col}, 1) AS INTEGER)
    )"""


def build(con: duckdb.DuckDBPyConnection, rules: list[dict]) -> None:
    rules_rows = off_rules_table(rules)
    con.execute(
        "CREATE OR REPLACE MACRO nut(n, k) AS "
        "list_extract(list_filter(n, x -> x.name = k), 1).\"100g\""
    )
    con.execute("CREATE OR REPLACE TABLE protein_rules (tag VARCHAR, score INTEGER, source VARCHAR, ord INTEGER)")
    con.executemany("INSERT INTO protein_rules VALUES (?, ?, ?, ?)", rules_rows)

    nutrient_cols = ",\n".join(
        f"CAST(nut(nutriments, '{name}') * {factor} AS DOUBLE) AS {field}"
        for field, (name, factor) in OFF_NUTRIENTS.items()
    )
    diet_map = "MAP {" + ", ".join(f"'{k}': '{v}'" for k, v in DIET_LABELS.items()) + "}"

    # Step 1: flatten and filter the raw products.
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE off_flat AS
        WITH src AS (
            SELECT *,
                   trim(code) AS raw_code,
                   list_filter(product_name, x -> x.text IS NOT NULL AND trim(x.text) <> '') AS pn
            FROM read_parquet('{PARQUET}')
            WHERE coalesce(obsolete, false) = false
        )
        SELECT
            raw_code,
            CASE WHEN length(raw_code) = 12 THEN '0' || raw_code
                 WHEN length(raw_code) = 14 AND raw_code LIKE '0%' THEN substr(raw_code, 2)
                 ELSE raw_code END AS barcode,
            coalesce(nullif(lang, ''), 'xx') AS lang,
            pn,
            coalesce(list_extract(list_filter(pn, x -> x.lang = 'main'), 1).text,
                     list_extract(pn, 1).text) AS main_name,
            nullif(trim(brands), '') AS brand,
            nullif(trim(serving_size), '') AS serving_label,
            TRY_CAST(serving_quantity AS DOUBLE) AS serving_g,
            TRY_CAST(product_quantity AS DOUBLE) AS package_amount,
            lower(nullif(trim(product_quantity_unit), '')) AS package_unit,
            quantity,
            coalesce(
                nut(nutriments, 'energy-kcal'),
                nut(nutriments, 'energy-kj') / 4.184,
                nut(nutriments, 'energy') / 4.184
            )::DOUBLE AS kcal,
            {nutrient_cols},
            nut(nutriments, 'alcohol')::DOUBLE AS alcohol_vol,
            nut(nutriments, 'polyols')::DOUBLE AS polyols_g,
            list_transform(list_filter(allergens_tags, t -> t LIKE 'en:%'), t -> substr(t, 4)) AS allergens,
            list_transform(list_filter(traces_tags, t -> t LIKE 'en:%'), t -> substr(t, 4)) AS traces,
            list_distinct(list_filter(
                list_concat(
                    list_transform(coalesce(labels_tags, []), t -> element_at({diet_map}, t)[1]),
                    CASE WHEN list_contains(ingredients_analysis_tags, 'en:vegan') THEN ['vegan'] ELSE [] END,
                    CASE WHEN list_contains(ingredients_analysis_tags, 'en:vegetarian') THEN ['vegetarian'] ELSE [] END
                ), x -> x IS NOT NULL)) AS diet,
            list_contains(ingredients_analysis_tags, 'en:non-vegan') AS non_vegan,
            list_transform(list_filter(countries_tags, t -> t LIKE 'en:%'), t -> substr(t, 4)) AS countries,
            categories_tags,
            last_modified_t
        FROM src
        WHERE len(pn) > 0
          AND {_gtin_sql('raw_code')}
          AND length(ltrim(raw_code, '0')) >= 3  -- placeholders like 00000000
        """
    )

    # Step 2: protein rule per product = matching rule on the most specific category tag.
    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE off_protein AS
        SELECT barcode, score, source FROM (
            SELECT t.barcode, r.score, r.source,
                   row_number() OVER (PARTITION BY t.barcode ORDER BY t.pos DESC, r.ord) AS rn
            FROM (SELECT barcode, unnest(categories_tags) AS tag,
                         generate_subscripts(categories_tags, 1) AS pos
                  FROM off_flat WHERE categories_tags IS NOT NULL) t
            JOIN protein_rules r ON r.tag = t.tag
        ) WHERE rn = 1
        """
    )

    # Step 2b: products without a matching category are matched by name.
    animal, plant = name_match_sql(rules, "main_name")
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE off_name_protein AS
        SELECT barcode,
               CASE WHEN a IS NOT NULL AND p IS NOT NULL THEN round((a + p) / 2)::INTEGER ELSE coalesce(a, p) END AS score,
               CASE WHEN a IS NOT NULL AND p IS NOT NULL THEN 'mixed'
                    WHEN a IS NOT NULL THEN 'animal' WHEN p IS NOT NULL THEN 'plant' END AS source
        FROM (
            SELECT barcode, {animal} AS a, {plant} AS p
            FROM off_flat
            WHERE barcode NOT IN (SELECT barcode FROM off_protein)
        )
        WHERE a IS NOT NULL OR p IS NOT NULL
        """
    )

    caps = " ".join(
        f"CASE WHEN {k} < 0 OR {k} > {cap} THEN NULL ELSE {k} END AS {k},"
        for k, cap in MICRO_CAPS.items()
        if k != "sodium_mg"
    )

    # Step 3: shared schema. One row per barcode (newest edit wins).
    con.execute(
        f"""
        CREATE OR REPLACE TABLE off_products AS
        SELECT * EXCLUDE (rn) FROM (
            SELECT
                'off:' || f.barcode AS id,
                'off' AS source,
                false AS is_generic,
                f.barcode,
                coalesce(
                    list_extract(list_filter(f.pn, x -> x.lang = 'main'), 1).text,
                    list_extract(f.pn, 1).text
                ) AS name,
                f.lang,
                map_from_entries(list_transform(
                    list_filter(f.named, (x, i) -> list_position(list_transform(f.named, y -> y.lang), x.lang) = i),
                    x -> {{'k': x.lang, 'v': trim(x.text)}}
                )) AS names,
                MAP {{}}::MAP(VARCHAR, VARCHAR[]) AS synonyms,
                f.brand,
                f.serving_g, f.serving_label, f.package_amount, f.package_unit,
                CASE WHEN f.package_unit IN ('ml', 'cl', 'l')
                       OR regexp_matches(lower(coalesce(f.quantity, '')), '\\d\\s*(ml|cl|l)\\b')
                     THEN 'ml' ELSE 'g' END AS unit,
                f.kcal, f.protein_g, f.carbs_g, f.sugar_g, f.fat_g, f.sat_fat_g, f.fiber_g,
                coalesce(f.salt_g, f.sodium_mg * 2.5 / 1000) AS salt_g,
                {caps}
                CASE WHEN coalesce(f.sodium_mg, f.salt_g / 2.5 * 1000) BETWEEN 0 AND 40000
                     THEN coalesce(f.sodium_mg, f.salt_g / 2.5 * 1000) END AS sodium_mg,
                f.alcohol_vol * 0.789 AS alcohol_g,  -- % vol -> g per 100 ml
                f.polyols_g,
                CASE
                    WHEN coalesce(f.protein_g, 0) < 1 THEN NULL
                    WHEN list_contains(f.diet, 'vegan') AND p.source = 'animal' THEN NULL
                    ELSE p.score
                END AS protein_quality,
                CASE
                    WHEN coalesce(f.protein_g, 0) < 1 THEN NULL
                    WHEN list_contains(f.diet, 'vegan') AND p.source = 'animal' THEN NULL
                    WHEN p.score IS NOT NULL THEN 'category'  -- by category tag or name
                END AS protein_quality_method,
                CASE
                    WHEN list_contains(f.diet, 'vegan') THEN 'plant'
                    WHEN p.source = 'animal' THEN 'animal'
                    WHEN p.source = 'plant' AND f.non_vegan THEN 'mixed'
                    WHEN p.source IS NOT NULL THEN p.source
                    WHEN f.non_vegan THEN 'mixed'
                END AS protein_source,
                coalesce(f.allergens, []) AS allergens,
                coalesce(f.traces, []) AS traces,
                coalesce(f.diet, []) AS diet,
                coalesce(f.countries, []) AS countries,
                []::STRUCT(name VARCHAR, g DOUBLE)[] AS portions,
                row_number() OVER (PARTITION BY f.barcode ORDER BY f.last_modified_t DESC NULLS LAST) AS rn
            FROM (
                -- names per language; the 'main' entry is filed under the product's language
                SELECT *, list_concat(
                    list_filter(pn, x -> x.lang <> 'main'),
                    list_transform(list_filter(pn, x -> x.lang = 'main'), x -> {{'lang': lang, 'text': x.text}})
                ) AS named
                FROM off_flat
            ) f
            LEFT JOIN (
                SELECT barcode, score, source FROM off_protein
                UNION ALL
                SELECT barcode, score, source FROM off_name_protein
            ) p USING (barcode)
            WHERE f.kcal IS NOT NULL
        ) WHERE rn = 1
        """
    )

OFF_URL = "https://huggingface.co/datasets/openfoodfacts/product-database/resolve/main/food.parquet"


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def download(refresh: bool) -> None:
    dest = RAW / "off" / "food.parquet"
    if dest.exists() and not refresh:
        return
    dest.parent.mkdir(parents=True, exist_ok=True)
    log("Downloading Open Food Facts (~8 GB, resumable)...")
    # curl resumes an interrupted download with -C -
    subprocess.run(["curl", "-fL", "-C", "-", "-o", str(dest), OFF_URL], check=True)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--refresh", action="store_true", help="download the dump again")
    ap.add_argument("--no-download", action="store_true", help="only use raw/off/food.parquet")
    args = ap.parse_args()

    t0 = time.time()
    if not args.no_download:
        download(args.refresh)
    if not PARQUET.exists():
        log(f"{PARQUET} is missing")
        return 1

    OUT.mkdir(exist_ok=True)
    (OUT / "tmp").mkdir(exist_ok=True)
    con = duckdb.connect()
    con.execute(f"SET temp_directory = '{OUT / 'tmp'}'")
    con.execute("SET memory_limit = '8GB'")
    con.execute("SET preserve_insertion_order = false")

    log("Processing Open Food Facts (takes a while)...")
    build(con, load_rules())
    report: dict = {
        "off_valid_name_barcode_kcal": con.execute("SELECT count(*) FROM off_products").fetchone()[0]
    }

    cols = ", ".join(COLUMNS + WORK)
    con.execute(
        f"""
        CREATE OR REPLACE TABLE all_foods AS
        SELECT *, {PLAUSIBILITY} AS drop_reason FROM (
          SELECT *, calc_kcal - 4 * coalesce(fiber_g, 0) AS calc_kcal_us FROM (
            SELECT *,
                4 * coalesce(protein_g, 0) + 4 * coalesce(carbs_g, 0) + 9 * coalesce(fat_g, 0)
                + 2 * coalesce(fiber_g, 0) + 7 * coalesce(alcohol_g, 0)
                - 1.6 * coalesce(polyols_g, 0) AS calc_kcal
            FROM (SELECT {cols} FROM off_products)
        ))
        WHERE kcal IS NOT NULL AND name IS NOT NULL AND trim(name) <> ''
        """
    )
    report["dropped_implausible"] = dict(
        con.execute(
            "SELECT drop_reason, count(*) FROM all_foods WHERE drop_reason IS NOT NULL "
            "GROUP BY ALL ORDER BY 2 DESC"
        ).fetchall()
    )
    # Round away float noise (OFF stores 32-bit floats: 6.30000019 -> 6.3).
    rounded = ", ".join(
        f"round({c}, 3) AS {c}" if c in NUTRIENTS else (f"round({c}, 1) AS {c}" if c in ("serving_g", "package_amount") else c)
        for c in COLUMNS
    )
    con.execute(f"CREATE OR REPLACE TABLE foods AS SELECT {rounded} FROM all_foods WHERE drop_reason IS NULL")
    report["kept"] = con.execute("SELECT count(*) FROM foods").fetchone()[0]
    for k, v in report["dropped_implausible"].items():
        log(f"  dropped {k}: {v:,}")
    log(f"  kept {report['kept']:,}")

    log("Writing out/foods.jsonl...")
    con.execute(f"COPY (SELECT * FROM foods ORDER BY id) TO '{OUT / 'foods.jsonl'}' (FORMAT JSON)")
    con.close()
    shutil.rmtree(OUT / "tmp", ignore_errors=True)
    report["seconds"] = round(time.time() - t0)
    (OUT / "build_report.json").write_text(json.dumps(report, indent=2))
    log(f"Done in {report['seconds']} s. Report: out/build_report.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
