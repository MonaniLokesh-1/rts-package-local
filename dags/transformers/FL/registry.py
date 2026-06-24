from .assessor import transform_assessor_response
from .tax import transform_tax_response


TRANSFORMER_REGISTRY = {
    "ALACHUA": {
        "assessor": transform_assessor_response,
        "tax": transform_tax_response,
    },
    "BAKER": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "BAY": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "BRADFORD": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "BREVARD": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "BROWARD": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "CALHOUN": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "CHARLOTTE": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "CITRUS": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "CLAY": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "COLLIER": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "COLUMBIA": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "DESOTO": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "DIXIE": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "DUVAL": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "ESCAMBIA": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "FLAGLER": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "FRANKLIN": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "GADSDEN": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "GILCHRIST": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "GLADES": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "GULF": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "HAMILTON": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "HARDEE": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "HENDRY": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "HERNANDO": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "HIGHLANDS": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "HILLSBOROUGH": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "HOLMES": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "INDIAN RIVER": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "JACKSON": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "JEFFERSON": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "LAFAYETTE": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "LAKE": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "LEE": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "LEON": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "LEVY": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "LIBERTY": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "MADISON": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "MANATEE": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "MARION": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "MARTIN": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "MIAMI-DADE": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "MONROE": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "NASSAU": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "OKALOOSA": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "OKEECHOBEE": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "ORANGE": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "OSCEOLA": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "PALM BEACH": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "PASCO": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "PINELLAS": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "POLK": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "PUTNAM": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "SANTA ROSA": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "SARASOTA": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "SEMINOLE": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "SAINT JOHNS": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "SAINT LUCIE": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "SUMTER": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "SUWANNEE": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "TAYLOR": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "UNION": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "VOLUSIA": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "WAKULLA": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "WALTON": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
    "WASHINGTON": {
        "assessor": transform_assessor_response,

        "tax": transform_tax_response,

    },
}
