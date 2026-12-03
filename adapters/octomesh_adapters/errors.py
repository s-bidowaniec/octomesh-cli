import re

from .base import ErrorCode

_HTTP_STATUS = re.compile(
    r"""(?:\b(?:raw_status_code|status(?:[_ ]code)?|(?:api\s+)?error(?:\s+code)?)["']?"""
    r"""\s*[:=]?\s*["']?|\bhttp(?:/\d(?:\.\d)?)?\s+|^\s*)"""
    r"""(401|403|408|429|5\d{2})\b"""
    r"""|\b(401|403|408|429|5\d{2})\s+(?:unauthorized|forbidden|request timeout"""
    r"""|too many requests|bad gateway|service unavailable|gateway timeout"""
    r"""|internal server error)""",
    re.IGNORECASE | re.MULTILINE,
)

_AUTH = re.compile(
    r"\b(?:unauthori[sz]ed|unauthenticated|"
    r"authentication[-_ ](?:failed|required|error)|"
    r"(?:invalid|incorrect|missing|expired)[-_ ](?:api[-_ ]key|(?:access[-_ ])?token|credentials)|"
    r"(?:api[-_ ]key|(?:access[-_ ])?token|credentials?) (?:is |are )?"
    r"(?:invalid|missing|required|expired|not set)|"
    r"not logged in|(?:log[ -]?in|sign[ -]?in) required|please (?:log|sign) in)\b"
)
_TRANSIENT = re.compile(
    r"\b(?:overload(?:ed|ing)?(?:_error)?|(?:at|out of|insufficient) capacity|"
    r"(?:server|service|model) (?:is )?(?:busy|unavailable)|temporarily unavailable|"
    r"gateway[ _-]time[ -]?out)\b"
)
_TIMEOUT = re.compile(r"\b(?:deadline[_ ]exceeded|timed?\s*out|time[ -]?out|etimedout)\b")
_RATE_LIMITED = re.compile(
    r"\b(?:rate[-_ ]limit(?:ed|_error|_exceeded)?|too many requests|"
    r"(?:insufficient|exceeded)[-_ ]quota|quota[-_ ](?:has been )?(?:exceeded|exhausted)|"
    r"resource_exhausted|"
    r"weekly limit|usage limit|out of usage credits|hit your limit|credit balance)\b"
)


def classify_cli_error(stderr: str, stdout: str, *additional_output: str) -> ErrorCode:
    text = "\n".join((stderr, stdout, *additional_output)).lower()
    codes = {int(first or second) for first, second in _HTTP_STATUS.findall(text)}
    rate_limited = _RATE_LIMITED.search(text)

    if 401 in codes:
        return ErrorCode.AUTH_ERROR
    if 429 in codes or (403 in codes and rate_limited):
        return ErrorCode.RATE_LIMITED
    if _AUTH.search(text):
        return ErrorCode.AUTH_ERROR
    if rate_limited:
        return ErrorCode.RATE_LIMITED
    if 408 in codes:
        return ErrorCode.TIMEOUT
    if any(code >= 500 for code in codes) or _TRANSIENT.search(text):
        return ErrorCode.TRANSIENT
    if _TIMEOUT.search(text):
        return ErrorCode.TIMEOUT
    return ErrorCode.EXEC_ERROR
