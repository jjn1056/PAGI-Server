#include "EXTERN.h"
#include "perl.h"
#include "XSUB.h"

/* No magic, overload, tied FETCH, or conversion of caller-owned scalars.
 * Any representation outside this subset goes to the reference code. */
static AV *plain_array(SV *r) {
    SV *a;
    if (!r || SvMAGICAL(r) || !SvROK(r)) return NULL;
    a = SvRV(r);
    if (SvTYPE(a) != SVt_PVAV || SvMAGICAL(a) || SvOBJECT(a)) return NULL;
    return (AV *)a;
}

static const char *bytes(pTHX_ SV *s, STRLEN *len) {
    if (!s || SvTYPE(s) >= SVt_PVLV || SvMAGICAL(s) || SvROK(s) || SvUTF8(s))
        return NULL;
    if (SvPOK(s)) {
        *len = SvCUR(s);
        return SvPVX(s);
    }
    if (SvIOK(s) && !SvNOK(s)) {
        SV *copy = sv_2mortal(newSVsv(s));
        return SvPV(copy, *len);
    }
    return NULL;
}

static int token(const char *p, STRLEN n) {
    STRLEN i;
    if (!n) return 0;
    for (i = 0; i < n; ++i) {
        unsigned char c = (unsigned char)p[i];
        if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
            (c >= '0' && c <= '9')) continue;
        if (!c || !strchr("!#$%&'*+-.^_`|~", c)) return 0;
    }
    return 1;
}

static int field_value(const char *p, STRLEN n) {
    STRLEN i;
    if (n && (p[0]==' ' || p[0]=='\t' || p[n-1]==' ' || p[n-1]=='\t'))
        return 0;
    for (i=0; i<n; ++i) {
        unsigned char c = (unsigned char)p[i];
        if ((c < 32 && c != 9) || c == 127) return 0;
    }
    return 1;
}

/* Both inputs are ASCII tokens. Never use locale-sensitive case folding. */
static int same_name(const char *p, const char *lower, STRLEN n) {
    STRLEN i;
    for (i=0; i<n; ++i) {
        char c = p[i];
        if (c >= 'A' && c <= 'Z') c += 'a' - 'A';
        if (c != lower[i]) return 0;
    }
    return 1;
}

static int valid_start(pTHX_ SV *headers) {
    AV *list = plain_array(headers);
    SSize_t i, count;
    int seen = 0;
    if (!list) return 0;
    count = av_len(list) + 1;
    for (i=0; i<count; ++i) {
        SV **entry = av_fetch(list, i, 0);
        AV *pair = entry ? plain_array(*entry) : NULL;
        SV **key, **val;
        STRLEN kn, vn, j;
        const char *k, *v;
        if (!pair || av_len(pair) != 1) return 0;
        key = av_fetch(pair, 0, 0);
        val = av_fetch(pair, 1, 0);
        if (!key || !val) return 0;
        k = bytes(aTHX_ *key, &kn);
        v = bytes(aTHX_ *val, &vn);
        if (!k || !v || !token(k, kn) || !field_value(v, vn)) return 0;
        /* One decimal field, with no integer conversion or size limit. */
        if (kn == 14 && same_name(k, "content-length", kn)) {
            if (seen || !vn) return 0;
            seen = 1;
            for (j=0; j<vn; ++j)
                if (v[j] < '0' || v[j] > '9') return 0;
        }
    }
    return 1;
}

MODULE = PAGI::Server::XS PACKAGE = PAGI::Server::XS
PROTOTYPES: DISABLE

int
_valid_start(headers)
    SV *headers
    CODE:
        RETVAL = valid_start(aTHX_ headers);
    OUTPUT:
        RETVAL
