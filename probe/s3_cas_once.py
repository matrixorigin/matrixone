"""One-time isolated S3 compare-and-swap probe; never prints connection details."""
import concurrent.futures
import datetime
import hashlib
import hmac
import os
import urllib.error
import urllib.parse
import urllib.request
import uuid


def sign(key, value):
    return hmac.new(key, value.encode(), hashlib.sha256).digest()


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def main():
    raw_endpoint = os.environ.get('PROBE_S3_ENDPOINT', '').strip()
    if not raw_endpoint:
        raise RuntimeError('missing_endpoint')
    if '://' not in raw_endpoint:
        raw_endpoint = 'https://' + raw_endpoint
    endpoint = urllib.parse.urlsplit(raw_endpoint)
    bucket = os.environ['PROBE_S3_BUCKET']
    region = os.environ['PROBE_S3_REGION']
    access_key = os.environ['PROBE_S3_ACCESS']
    secret_key = os.environ['PROBE_S3_SECRET']
    if endpoint.scheme not in ('http', 'https') or not endpoint.netloc or endpoint.query or endpoint.fragment:
        raise RuntimeError('invalid_endpoint_format')
    # UUID makes this test independent of all existing keys and other attempts.
    key = 'ci-isolated-cas-probe/' + uuid.uuid4().hex
    path = endpoint.path.rstrip('/') + '/' + urllib.parse.quote(bucket, safe='') + '/' + urllib.parse.quote(key, safe='/')
    url = urllib.parse.urlunsplit((endpoint.scheme, endpoint.netloc, path, '', ''))
    opener = urllib.request.build_opener(NoRedirect())

    def request(method, body=b'', condition=None):
        now = datetime.datetime.now(datetime.timezone.utc)
        timestamp = now.strftime('%Y%m%dT%H%M%SZ')
        date = now.strftime('%Y%m%d')
        payload_hash = hashlib.sha256(body).hexdigest()
        headers = {'host': endpoint.netloc, 'x-amz-content-sha256': payload_hash, 'x-amz-date': timestamp}
        if condition:
            headers[condition[0].lower()] = condition[1]
        names = ';'.join(sorted(headers))
        canonical = ''.join(k + ':' + headers[k].strip() + '\n' for k in sorted(headers))
        canonical_request = '\n'.join((method, path, '', canonical, names, payload_hash))
        scope = '/'.join((date, region, 's3', 'aws4_request'))
        to_sign = '\n'.join(('AWS4-HMAC-SHA256', timestamp, scope,
                             hashlib.sha256(canonical_request.encode()).hexdigest()))
        signing_key = sign(sign(sign(sign(('AWS4' + secret_key).encode(), date), region), 's3'), 'aws4_request')
        signature = hmac.new(signing_key, to_sign.encode(), hashlib.sha256).hexdigest()
        headers['authorization'] = ('AWS4-HMAC-SHA256 Credential=' + access_key + '/' + scope
                                    + ', SignedHeaders=' + names + ', Signature=' + signature)
        req = urllib.request.Request(url, data=body if method == 'PUT' else None, headers=headers, method=method)
        try:
            with opener.open(req, timeout=15) as response:
                return response.status, response.headers.get('ETag'), response.read(256)
        except urllib.error.HTTPError as error:
            return error.code, None, b''

    # The initial PUT may succeed server-side even if the response is lost.
    # A unique random key is safe to delete regardless of the outcome.
    created = True
    try:
        status, etag, _ = request('PUT', b'initial-' + uuid.uuid4().hex.encode(), ('if-none-match', '*'))
        if status not in (200, 201) or not etag:
            raise RuntimeError('initial_write_' + str(status))
        second, _, _ = request('PUT', b'must-not-overwrite', ('if-none-match', '*'))
        if second != 412:
            raise RuntimeError('if_none_match_not_enforced_' + str(second))
        status, etag, _ = request('GET')
        if status != 200 or not etag:
            raise RuntimeError('read_etag_' + str(status))
        one, new_etag, _ = request('PUT', b'new-' + uuid.uuid4().hex.encode(), ('if-match', etag))
        if one not in (200, 201) or not new_etag or new_etag == etag:
            raise RuntimeError('matching_update_' + str(one))
        stale, _, _ = request('PUT', b'stale-must-fail', ('if-match', etag))
        if stale != 412:
            raise RuntimeError('stale_if_match_not_enforced_' + str(stale))
        def writer(_):
            payload = b'concurrent-' + uuid.uuid4().hex.encode()
            return request('PUT', payload, ('if-match', new_etag))[0], payload
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
            outcomes = list(executor.map(writer, range(2)))
        winners = [payload for status, payload in outcomes if status in (200, 201)]
        losers = [status for status, _ in outcomes if status not in (200, 201)]
        if len(winners) != 1 or len(losers) != 1 or losers[0] not in (409, 412):
            raise RuntimeError('concurrent_compare_and_swap_' + '_'.join(map(str, sorted(status for status, _ in outcomes))))
        status, _, contents = request('GET')
        if status != 200 or contents != winners[0]:
            raise RuntimeError('concurrent_winner_not_retained')
        print('CAS_PROBE if_none_match=pass if_match=pass stale=pass concurrent=pass')
    finally:
        if created:
            status, _, _ = request('DELETE')
            print('CAS_PROBE cleanup=' + ('success' if status in (200, 204) else 'failed_' + str(status)))
            if status not in (200, 204):
                raise RuntimeError('cleanup_failed')


try:
    main()
except Exception as error:
    # Neither request URLs nor exception details may expose credentials.
    print('CAS_PROBE result=failed reason=' + (str(error) if isinstance(error, RuntimeError) else type(error).__name__))
    raise SystemExit(1)
