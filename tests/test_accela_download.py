"""An Accela attachment download puts a <script> tag in front of a file over
about 240 KB; every Accela reader keeps the PDF behind it (until 2026-12-24
such a report read as "not downloaded")."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402

PDF = b'%PDF-1.7\n1 0 obj\n<< /Type /Catalog >>\nendobj\n' + b'0' * 300000 + b'\n%%EOF\n'
SCRIPT = (b"<script>window.top.document.getElementById('PBO_ID_KEY_0000000000').style.display='none';"
          b"window.top.document.getElementById('PBO_ID_KEY_0000000000_IFRAME').style.display='none';</script>")
PAGE = '<form><input type="hidden" name="__VIEWSTATE" value="x"></form>'


class _Answer:
    def __init__(self, content, status=200, kind='application/octet-stream'):
        self.content, self.status_code, self.headers = content, status, {'content-type': kind}
        self.text = content.decode('latin-1')


class PrefixTests(unittest.TestCase):

    def test_a_plain_pdf_is_returned_as_it_is(self):
        self.assertIs(dp._accela_pdf(PDF), PDF)

    def test_the_script_tag_in_front_of_a_large_file_is_cut(self):
        self.assertEqual(dp._accela_pdf(SCRIPT + PDF), PDF)
        self.assertEqual(dp._accela_pdf(b'\r\n ' + SCRIPT + b'\r\n' + PDF), PDF)

    def test_a_page_that_is_not_a_file_is_no_pdf(self):
        self.assertEqual(dp._accela_pdf(b'<html><body>An error has occurred. %PDF- </body></html>'), b'')
        self.assertEqual(dp._accela_pdf(b'<script>alert(1)</script><html>no file</html>'), b'')
        self.assertEqual(dp._accela_pdf(b''), b'')
        self.assertEqual(dp._accela_pdf(None), b'')

    def test_a_marker_deep_inside_another_document_is_not_taken_for_a_pdf(self):
        self.assertEqual(dp._accela_pdf(b'<script>x</script>' + b' ' * 5000 + PDF), b'')


class ReaderTests(unittest.TestCase):
    """Each reader's own download step."""

    def session(self, cls, **attrs):
        s = object.__new__(cls)
        for k, v in attrs.items():
            setattr(s, k, v)
        return s

    def check(self, s, page):
        for body, want in ((PDF, PDF), (SCRIPT + PDF, PDF)):
            with mock.patch.object(type(s), '_post', return_value=_Answer(body)):
                self.assertEqual(s.download(page, 'ctl00$link'), want)
        with mock.patch.object(type(s), '_post', return_value=_Answer(b'<html>sign in</html>', kind='text/html')):
            self.assertNotEqual(s.download(page, 'ctl00$link')[:5], b'%PDF-')

    def test_denver(self):
        self.check(self.session(dp._DnvSession), PAGE)

    def test_allegheny_and_the_ohio_districts(self):
        self.check(self.session(dp._AchdSession, attach_url='https://example.invalid/attach'), PAGE)

    def test_davis_county(self):
        self.check(self.session(dp._DvsSession), PAGE)

    def test_washoe_county(self):
        self.check(self.session(dp._WashSession), _Answer(PAGE.encode()))

    def test_buncombe_county(self):
        s = self.session(dp._AchdSession, attach_url='https://example.invalid/attach')
        with mock.patch.object(dp._AchdSession, '_post', return_value=_Answer(SCRIPT + PDF)):
            self.assertEqual(dp._bnc_download(s, PAGE, 'ctl00$link'), (PDF, ''))
        with mock.patch.object(dp._AchdSession, '_post', return_value=_Answer(b'PK\x03\x04 a spreadsheet')):
            self.assertEqual(dp._bnc_download(s, PAGE, 'ctl00$link'), (b'', 'other'))
        with mock.patch.object(dp._AchdSession, '_post', return_value=_Answer(b'<html>error</html>', kind='text/html')):
            with self.assertRaises(RuntimeError):
                dp._bnc_download(s, PAGE, 'ctl00$link')


if __name__ == '__main__':
    unittest.main()
