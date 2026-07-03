"""
Production Grade Product Generator

Generates the complete master product catalog completely in-memory.

No CSV files.
No datasets folder.
No output directory.

Flow

Generate Products
        ↓
Return list[dict]
        ↓
PostgreSQL Batch Insert
"""

from __future__ import annotations

import logging
import random

from configs.settings import (
    PRODUCT_CATALOG_SIZE,
    PRODUCT_GENERATOR_SEED,
    DEFAULT_CURRENCY,
    DEFAULT_PRODUCT_STATUS,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)

random.seed(PRODUCT_GENERATOR_SEED)

###############################################################################
# MASTER PRODUCT CATALOG
###############################################################################

PRODUCTS = [

    ("Apple","iPhone 16","Electronics","Smartphones",899.00),
    ("Apple","iPhone 16 Plus","Electronics","Smartphones",999.00),
    ("Apple","iPhone 16 Pro","Electronics","Smartphones",1099.00),
    ("Apple","MacBook Air M4","Electronics","Laptops",1199.00),

    ("Samsung","Galaxy S25","Electronics","Smartphones",849.00),
    ("Samsung","Galaxy S25 Ultra","Electronics","Smartphones",1299.00),

    ("Google","Pixel 10 Pro","Electronics","Smartphones",999.00),

    ("OnePlus","OnePlus 13","Electronics","Smartphones",799.00),

    ("Nothing","Phone 3","Electronics","Smartphones",699.00),

    ("Dell","XPS 13","Electronics","Laptops",1499.00),

    ("HP","Spectre x360","Electronics","Laptops",1699.00),

    ("Lenovo","ThinkPad X1 Carbon","Electronics","Laptops",1899.00),

    ("ASUS","ROG Zephyrus G16","Electronics","Laptops",1999.00),

    ("Sony","WH-1000XM6","Electronics","Headphones",399.00),

    ("Sony","PlayStation 5 Slim","Gaming","Consoles",499.00),

    ("Microsoft","Xbox Series X","Gaming","Consoles",499.00),

    ("Nintendo","Switch OLED","Gaming","Consoles",349.00),

    ("LG","UltraGear 27GR95QE","Electronics","Monitors",799.00),

    ("Garmin","Fenix 8","Electronics","Smart Watches",999.00),

    ("Apple","Watch Series 10","Electronics","Smart Watches",429.00),

    ("Nike","Air Max 270","Fashion","Footwear",159.99),

    ("Nike","Pegasus 41","Fashion","Footwear",149.99),

    ("Adidas","Ultraboost 5","Fashion","Footwear",189.99),

    ("Puma","RS-X","Fashion","Footwear",119.99),

    ("New Balance","9060","Fashion","Footwear",179.99),

    ("ASICS","Gel Nimbus 27","Fashion","Footwear",189.99),

    ("Jordan","Air Jordan 4 Retro","Fashion","Footwear",219.99),

    ("Levi's","511 Slim Fit Jeans","Fashion","Apparel",79.99),

    ("Tommy Hilfiger","Classic Polo","Fashion","Apparel",59.99),

    ("Calvin Klein","Logo Hoodie","Fashion","Apparel",89.99),

    ("CeraVe","Hydrating Cleanser","Beauty","Skincare",16.99),

    ("Cetaphil","Gentle Skin Cleanser","Beauty","Skincare",15.99),

    ("The Ordinary","Niacinamide 10%","Beauty","Skincare",12.99),

    ("Maybelline","Fit Me Foundation","Beauty","Makeup",9.99),

    ("Dyson","V15 Detect Vacuum","Home","Appliances",749.00),

    ("Philips","Air Fryer XL","Home","Kitchen",199.00),

    ("Ninja","Professional Blender","Home","Kitchen",149.00),

    ("Bosch","Professional Drill","Hardware","Power Tools",179.00),

    ("DeWalt","Circular Saw","Hardware","Power Tools",249.00),

    ("Stanley","Claw Hammer","Hardware","Hand Tools",19.99),

    ("James Clear","Atomic Habits","Books","Self Help",18.99),

    ("Robert C. Martin","Clean Code","Books","Programming",39.99),

    ("Martin Kleppmann","Designing Data-Intensive Applications","Books","Programming",54.99),

    ("Nescafe","Gold Coffee","Grocery","Beverages",12.99),

    ("Kellogg's","Corn Flakes","Grocery","Breakfast",5.99),

    ("Yonex","Astrox 100ZZ","Sports","Equipment",229.00),

    ("Wilson","Clash 100 Tennis Racket","Sports","Equipment",249.00),

    ("Michelin","Pilot Sport Tire","Automotive","Tires",189.00),

    ("Castrol","EDGE Engine Oil","Automotive","Lubricants",39.99),

    ("Logitech","MX Master 3S","Office","Accessories",99.99),

    ("Canon","PIXMA G3770 Printer","Office","Printers",199.00),

    ("LEGO","Technic Ferrari Daytona SP3","Toys","Building Blocks",449.00),

    ("Barbie","Dreamhouse","Toys","Dolls",249.00),

    ("Pedigree","Adult Dog Food","Pet Supplies","Dog Food",34.99),

    ("Whiskas","Ocean Fish Cat Food","Pet Supplies","Cat Food",24.99),

]


###############################################################################
# GENERATOR
###############################################################################


def generate_products():

    logger.info(
        "Generating %d products...",
        PRODUCT_CATALOG_SIZE
    )

    products = []

    for i in range(1, PRODUCT_CATALOG_SIZE + 1):

        brand, model, category, subcategory, base_price = random.choice(PRODUCTS)

        products.append(

            {

                "product_id": f"P{i:06d}",

                "product_name": f"{brand} {model}",

                "category": category,

                "subcategory": subcategory,

                "brand": brand,

                "price": round(base_price, 2),

                "currency": DEFAULT_CURRENCY,

                "inventory_quantity": random.randint(0, 1000),

                "product_status": random.choice(DEFAULT_PRODUCT_STATUS),

                "launch_date":                 f"{random.randint(2020, 2026)}-"
                f"{random.randint(1, 12):02d}-"
                f"{random.randint(1, 28):02d}"

            }

        )

    validate_products(products)

    logger.info(
        "Successfully generated %d products.",
        len(products)
    )

    return products


###############################################################################
# VALIDATION
###############################################################################


def validate_products(products):

    logger.info("Validating generated products...")

    if len(products) != PRODUCT_CATALOG_SIZE:

        raise ValueError(
            f"Expected {PRODUCT_CATALOG_SIZE} products "
            f"but generated {len(products)}."
        )

    product_ids = [p["product_id"] for p in products]

    if len(product_ids) != len(set(product_ids)):

        raise ValueError(
            "Duplicate product_id values detected."
        )

    required_columns = {

        "product_id",
        "product_name",
        "category",
        "subcategory",
        "brand",
        "price",
        "currency",
        "inventory_quantity",
        "product_status",
        "launch_date",

    }

    for product in products:

        missing = required_columns - set(product.keys())

        if missing:

            raise ValueError(

                f"Missing columns {missing}"

            )

    logger.info("Validation completed successfully.")


###############################################################################
# MAIN
###############################################################################


def main():

    products = generate_products()

    print()

    print("=" * 80)
    print("PRODUCT GENERATION SUMMARY")
    print("=" * 80)

    print(f"Total Products : {len(products)}")

    print()

    print("First Product")

    print(products[0])

    print()

    print("Last Product")

    print(products[-1])

    print()

    print("Generation Completed Successfully.")


if __name__ == "__main__":

    main()