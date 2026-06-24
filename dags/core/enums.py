from enum import Enum


class CallbackStatus(Enum):
    FAILED  = "failed"
    SUCCESS = "success"


class SiteType(Enum):
    RECORDER = "recorder"
    TAX      = "tax"
    COURT    = "court"
    ASSESSOR = "assessor"


class BranchTask(Enum):
    NEW_ORDER       = "NEW_ORDER"
    ADDITIONAL_NAME = "ADDITIONAL_NAME"


class Timeouts(Enum):
    SHORT_TO    = 2.5
    LONG_TO     = 25.0
    CLICK_PAUSE = 0.25
    NAV_PAUSE   = 0.35


class AssessorScreenshotTypes(Enum):
    ADDRESS_SEARCHED      = "address_searched"
    NO_RECORD_FOUND       = "no_record_found"
    MULTIPLE_RECORD_FOUND = "multiple_record_found"
    ASSESSOR_DATA         = "assessor_data"
    DOCUMENT_DATA         = "document_data"

    def get_display_name(self):
        return self.value.replace("_", " ").title()


class TaxPayStatus(Enum):
    PAID       = "PAID"
    DELINQUENT = "DELINQUENT"
    DELQ       = "DELQ"
    DUE        = "DUE"
    UNPAID     = "UNPAID"

    @classmethod
    def is_settled(cls, status: str) -> bool:
        return status in {cls.PAID.value, cls.DELINQUENT.value, cls.DELQ.value}

    @classmethod
    def is_due(cls, status: str) -> bool:
        return status in {cls.DUE.value, cls.UNPAID.value}


class TaxScreenshotTypes(Enum):
    TAX_DATA        = "tax_data"
    NO_RECORD_FOUND = "no_record_found"
    PARCEL_INPUT    = "parcel_input"

    def get_display_name(self):
        return self.value.replace("_", " ").title()


class RecorderScreenshotTypes(Enum):
    NAME_SEARCHED            = "name_searched"
    TOTAL_RECORDS            = "total_records"
    NO_RECORD_FOUND          = "no_record_found"
    RECORDER_DOCUMENT_DATA   = "recorder_document"
    RESTRICTED_DOCUMENT_DATA = "restricted_document"


class CourtScreenshotTypes(Enum):
    NAME_SEARCHED = "name_searched"
    NO_RECORD_FOUND = "no_record_found"
    SEARCH_RESULT = "search_result"
    CASE_RESULT   = "case_result"
