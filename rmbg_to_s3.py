#!/usr/bin/env python3
# rmbg_to_s3.py

import os
import io
import sys
import csv
import shutil
import hashlib
import logging
import argparse
import threading
from dataclasses import dataclass
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Optional, List, Dict
from urllib.parse import urlparse

import requests
from PIL import Image
from tenacity import retry, wait_exponential, stop_after_attempt, retry_if_exception_type
from tqdm import tqdm

# .env 지원
try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass

# ---------- 로깅 ----------
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("rmbg")

# ---------- S3 ----------
import boto3
from botocore.exceptions import ClientError

def get_s3_client(region: str):
    return boto3.client("s3", region_name=region)

# ---------- 데이터 구조 ----------
@dataclass
class JobResult:
    source_url: str
    s3_key: Optional[str]
    s3_url: Optional[str]
    status: str
    error: Optional[str]

# ---------- 유틸 ----------
IMAGE_EXTS = {".jpg", ".jpeg", ".png", ".webp", ".bmp", ".gif", ".tiff"}

def has_image_extension(url: str) -> bool:
    # 쿼리스트립 후 확장자 판별
    filename = url.split("/")[-1].split("?")[0]
    ext = os.path.splitext(filename)[1].lower()
    return ext in IMAGE_EXTS

def make_key_from_url(prefix: str, url: str) -> str:
    """
    URL 기반으로 안정적인 키 생성 (파일명 + URL 해시 16자)
    예: removebg/abc-0123deadbeefcafe.png
    """
    h = hashlib.sha256(url.encode("utf-8")).hexdigest()[:16]
    filename = url.split("/")[-1].split("?")[0]
    base = os.path.splitext(filename)[0] or "image"
    if prefix and not prefix.endswith("/"):
        prefix = prefix + "/"
    return f"{prefix}{base}-{h}.png"

# 변환된 PNG가 이미 RGBA면 그대로 사용 (flatten 방지)
def passthrough_png(img_bytes: bytes) -> bytes:
    return img_bytes

def s3_exists(s3, bucket: str, key: str) -> bool:
    try:
        s3.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code")
        if code in ("404", "NotFound"):
            return False
        raise

# ---------- 예외 ----------
class FatalHTTPError(RuntimeError):
    """403 등 '즉시 중단'해야 하는 HTTP 에러."""
    pass

# ---------- 네트워크 (requests) ----------
DEFAULT_HEADERS = {
    # 일부 서버가 UA 없으면 403 반환
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "image/avif,image/webp,image/apng,image/*,*/*;q=0.8",
    "Accept-Language": "ko,en;q=0.9",
    "Connection": "keep-alive",
}
def _headers_with_referer(url: str, referer: Optional[str] = None) -> Dict[str, str]:
    h = dict(DEFAULT_HEADERS)
    if referer:
        h["Referer"] = referer
    else:
        try:
            p = urlparse(url)
            h["Referer"] = f"{p.scheme}://{p.netloc}"
        except Exception:
            pass
    # 브라우저 힌트 비슷하게 추가(통과 확률↑, 하지만 만능은 아님)
    h.setdefault("Sec-Fetch-Site", "same-origin")
    h.setdefault("Sec-Fetch-Mode", "no-cors")
    h.setdefault("Sec-Fetch-Dest", "image")
    h.setdefault("sec-ch-ua", '"Chromium";v="124", "Not:A-Brand";v="99"')
    h.setdefault("sec-ch-ua-mobile", "?0")
    h.setdefault("sec-ch-ua-platform", '"macOS"')
    return h

# 403은 즉시 실패(Fatal) → 재시도하지 않음
@retry(wait=wait_exponential(multiplier=1, min=1, max=10),
       stop=stop_after_attempt(5),
       retry=retry_if_exception_type((requests.RequestException, RuntimeError)))
def fetch_bytes(url: str, timeout: int = 25, referer: Optional[str] = None) -> bytes:
    with requests.Session() as s:
        s.headers.update(_headers_with_referer(url, referer))
        r = s.get(url, timeout=timeout, allow_redirects=True, stream=True)
        if r.status_code == 403:
            # 즉시 실패
            raise FatalHTTPError(f"Fatal download error: {r.status_code}")
        if r.status_code != 200:
            raise RuntimeError(f"Download failed: {r.status_code}")
        return r.content

# ---------- Playwright (브라우저) ----------
def is_dior_like(url: str) -> bool:
    host = urlparse(url).netloc.lower()
    return "dior.com" in host

def fetch_bytes_browser(url: str, referer: Optional[str] = None, timeout: int = 25) -> bytes:
    """
    Headless Chromium으로 실제 브라우저 지문/쿠키를 동원해 받아오기.
    - referer 지정 가능(옵션)
    - 403은 즉시 Fatal
    """
    try:
        from playwright.sync_api import sync_playwright
    except Exception as e:
        raise RuntimeError(
            "Playwright가 설치되어 있지 않습니다. "
            "pip install playwright && playwright install chromium 이후 다시 시도하세요."
        ) from e

    # timeout(ms) 변환
    goto_timeout = timeout * 1000

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        context = browser.new_context()  # 기본 헤더/HTTP2/TLS 지문 등 브라우저가 처리
        page = context.new_page()

        # goto의 referer는 옵션으로 넘길 수 있음
        try:
            resp = page.goto(url, timeout=goto_timeout, referer=referer)
        except Exception as e:
            context.close()
            browser.close()
            raise RuntimeError(f"Browser navigation error: {e}") from e

        if resp is None:
            context.close()
            browser.close()
            raise RuntimeError("No response from browser request")

        status = resp.status
        if status == 403:
            logger.error(f"Fatal HTTP: {url} -> Fatal download error: 403")
            context.close()
            browser.close()
            raise FatalHTTPError("Fatal download error: 403")
        if status != 200:
            context.close()
            browser.close()
            raise RuntimeError(f"Browser download failed: {status}")

        # 바이트 수집
        try:
            body = resp.body()
        except Exception as e:
            context.close()
            browser.close()
            raise RuntimeError(f"Failed to read body in browser: {e}") from e

        context.close()
        browser.close()
        return body

# ---------- RMBG-2.0 로컬 추론 (CPU 고정, 스레드 안전) ----------
_local_model = None
_local_transform = None
_init_lock = threading.Lock()

def _postprocess_alpha(mask_img: Image.Image) -> Image.Image:
    """
    선택적 마스크 후처리:
    - ALPHA_THRESHOLD(0~255) 환경변수로 배경을 더 깔끔히 제거(기본 0=사용 안 함)
    """
    th = int(os.getenv("ALPHA_THRESHOLD", "0"))
    if th <= 0:
        return mask_img
    # 회색조(L) 이미지에 임계값 적용
    lut = [0 if i < th else i for i in range(256)]
    return mask_img.point(lut, mode="L")

def rmbg_inference(image_bytes: bytes, hf_token: str) -> bytes:
    """
    로컬에서 briaai/RMBG-2.0 가중치를 로드해 알파 PNG 생성.
    - CPU 고정
    - 최초 1회만 로드
    - transformers 버전 차이 폴백 처리
    """
    import torch
    from PIL import Image
    from torchvision import transforms as TV

    global _local_model, _local_transform

    if _local_model is None:
        with _init_lock:
            if _local_model is None:
                # transformers 버전에 따른 폴백
                loader = None
                try:
                    from transformers import AutoModelForImageSegmentation
                    def _load():
                        return AutoModelForImageSegmentation.from_pretrained(
                            "briaai/RMBG-2.0",
                            trust_remote_code=True,
                            token=hf_token,
                            torch_dtype=torch.float32,
                            device_map=None,
                            low_cpu_mem_usage=False
                        )
                    loader = _load
                except Exception:
                    try:
                        from transformers import AutoModelForSemanticSegmentation
                        def _load():
                            return AutoModelForSemanticSegmentation.from_pretrained(
                                "briaai/RMBG-2.0",
                                trust_remote_code=True,
                                token=hf_token,
                                torch_dtype=torch.float32,
                                device_map=None,
                                low_cpu_mem_usage=False
                            )
                        loader = _load
                    except Exception:
                        from transformers import AutoModel
                        def _load():
                            return AutoModel.from_pretrained(
                                "briaai/RMBG-2.0",
                                trust_remote_code=True,
                                token=hf_token,
                                torch_dtype=torch.float32,
                                device_map=None,
                                low_cpu_mem_usage=False
                            )
                        loader = _load

                _local_model = loader()
                _local_model.eval()

                image_size = (1024, 1024)
                _local_transform = TV.Compose([
                    TV.Resize(image_size),
                    TV.ToTensor(),
                    TV.Normalize([0.485, 0.456, 0.406],
                                 [0.229, 0.224, 0.225]),
                ])
                logger.info("RMBG-2.0 model loaded (CPU)")

    # 2) 입력 준비 (CPU)
    img = Image.open(io.BytesIO(image_bytes)).convert("RGB")
    inp = _local_transform(img).unsqueeze(0)  # CPU 텐서

    # 3) 추론 (CPU)
    import torch
    from torchvision import transforms as T
    with torch.no_grad():
        out = _local_model(inp)
        if isinstance(out, (list, tuple)):
            preds = out[-1].sigmoid()
        elif hasattr(out, "logits"):
            preds = out.logits.sigmoid()
        else:
            try:
                preds = out[-1].sigmoid()
            except Exception:
                raise RuntimeError("Unexpected model output format")

    # 4) 마스크를 알파 채널로 합성 → RGBA PNG
    pred = preds[0].squeeze()
    pred_pil = T.ToPILImage()(pred)
    mask = pred_pil.resize(img.size)
    mask = _postprocess_alpha(mask)

    rgba = img.convert("RGBA")
    rgba.putalpha(mask)

    outbuf = io.BytesIO()
    rgba.save(outbuf, format="PNG")
    return outbuf.getvalue()

# ---------- S3 업로드 ----------
def upload_png_to_s3(s3, bucket: str, region: str, key: str,
                     png_bytes: bytes, public: bool = True,
                     cache_sec: int = 31536000) -> str:
    extra = {"ContentType": "image/png"}
    if cache_sec:
        extra["CacheControl"] = f"public, max-age={cache_sec}"
    s3.upload_fileobj(io.BytesIO(png_bytes), bucket, key, ExtraArgs=extra)
    if public:
        return f"https://{bucket}.s3.{region}.amazonaws.com/{key}"
    return f"s3://{bucket}/{key}"

# ---------- 입력/출력(엑셀/CSV) ----------
def load_urls_from_excel(excel_path: str, sheet: str, url_col: str) -> List[str]:
    import pandas as pd
    df = pd.read_excel(excel_path, sheet_name=sheet)
    if url_col not in df.columns:
        raise RuntimeError(f"엑셀 시트에 '{url_col}' 컬럼이 없습니다. (컬럼들: {list(df.columns)})")
    urls = [str(u).strip() for u in df[url_col].tolist() if str(u).strip().startswith("http")]
    return urls

def write_results_csv(results: List[JobResult], out_path: str):
    with open(out_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["source_url", "status", "s3_key", "s3_url", "error"])
        for r in results:
            w.writerow([r.source_url, r.status, r.s3_key or "", r.s3_url or "", r.error or ""])
    logger.info(f"결과 CSV 저장: {out_path}")

def load_urls_from_results_csv(csv_path: str, only_status: List[str]) -> List[str]:
    """rmbg_results.csv에서 특정 status의 source_url만 추출"""
    urls: List[str] = []
    only = set(s.strip().upper() for s in only_status)
    with open(csv_path, newline="", encoding="utf-8") as f:
        rd = csv.DictReader(f)
        for row in rd:
            st = (row.get("status") or "").strip().upper()
            src = (row.get("source_url") or "").strip()
            if src and (not only or st in only):
                urls.append(src)
    return urls

def update_excel_with_urls(
    excel_path: str,
    sheet: str,
    url_col: str,
    out_col: str,
    results: List[JobResult],
    out_excel: Optional[str] = None,
    use_hyperlink: bool = False,
):
    """
    처리 결과의 s3_url을 원본 엑셀에 새 컬럼(out_col)로 기록.
    - out_excel 지정 시 그 파일로 저장, 아니면 '원본명_with_rmbg.xlsx'로 저장
    - use_hyperlink=True면 엑셀 HYPERLINK 수식으로 저장
    """
    import pandas as pd

    logger.info(f"엑셀 업데이트 시작: sheet='{sheet}', write_col='{out_col}'")
    df = pd.read_excel(excel_path, sheet_name=sheet)

    # URL -> s3_url 매핑 (OK, SKIP_EXISTS)
    mapping: Dict[str, str] = {}
    for r in results:
        if r.s3_url:
            mapping[str(r.source_url).strip()] = r.s3_url

    if out_col not in df.columns:
        df[out_col] = ""

    # 행 단위 업데이트
    for idx, u in df[url_col].items():
        s3 = mapping.get(str(u).strip())
        if s3:
            df.at[idx, out_col] = f'=HYPERLINK("{s3}", "S3 URL")' if use_hyperlink else s3

    # 저장 경로 결정
    if not out_excel:
        base, ext = os.path.splitext(excel_path)
        out_excel = f"{base}_with_rmbg.xlsx"

    # 원본 백업
    try:
        backup = f"{excel_path}.bak"
        shutil.copy2(excel_path, backup)
        logger.info(f"원본 백업 생성: {backup}")
    except Exception:
        pass

    with pd.ExcelWriter(out_excel, engine="openpyxl") as writer:
        df.to_excel(writer, sheet_name=sheet, index=False)
    logger.info(f"엑셀 업데이트 완료: {out_excel}")

# ---------- DIOR referer 매핑 ----------
def load_referer_map(path: Optional[str]) -> Dict[str, str]:
    """
    CSV: image_url,referer_url
    """
    m: Dict[str, str] = {}
    if not path:
        return m
    with open(path, newline="", encoding="utf-8") as f:
        rd = csv.DictReader(f)
        for row in rd:
            img = (row.get("image_url") or "").strip()
            ref = (row.get("referer_url") or "").strip()
            if img and ref:
                m[img] = ref
    return m

# ---------- 처리 파이프라인 ----------
def process_one(url: str, hf_token: str, s3, bucket: str, region: str,
                prefix: str, overwrite: bool,
                use_browser_for_dior: bool,
                dior_default_referer: Optional[str],
                referer_map: Dict[str, str]) -> JobResult:
    try:
        # 0) 이미지 확장자 빠른 스킵 → 실패로 기록하지 않음
        if not has_image_extension(url):
            return JobResult(url, None, None, "SKIP_NON_IMAGE", "URL has no image extension")

        key = make_key_from_url(prefix, url)

        # 중복 체크
        if not overwrite and s3_exists(s3, bucket, key):
            public_url = f"https://{bucket}.s3.{region}.amazonaws.com/{key}"
            return JobResult(url, key, public_url, "SKIP_EXISTS", None)

        # referer 결정(있으면 사용)
        referer = referer_map.get(url) or dior_default_referer

        # 1) 원본 다운로드: DIOR은 브라우저, 그 외는 requests
        if use_browser_for_dior and is_dior_like(url):
            orig = fetch_bytes_browser(url, referer=referer, timeout=25)
        else:
            orig = fetch_bytes(url, referer=referer, timeout=25)

        # 2) 배경 제거 (로컬 RMBG-2.0)
        out = rmbg_inference(orig, hf_token)

        # 3) RGBA PNG 그대로 업로드
        png = passthrough_png(out)

        # 4) S3 업로드
        public_url = upload_png_to_s3(s3, bucket, region, key, png)
        return JobResult(url, key, public_url, "OK", None)

    except FatalHTTPError as e:
        # 즉시 실패로 기록
        logger.error(f"Fatal HTTP: {url} -> {e}")
        return JobResult(url, None, None, "FAIL", str(e))
    except Exception as e:
        logger.exception(f"Failed: {url}")
        return JobResult(url, None, None, "FAIL", str(e))

# ---------- 엔트리포인트 ----------
def main():
    parser = argparse.ArgumentParser(description="RMBG-2.0 배경 제거 후 S3 업로드 (엑셀 URL 일괄 처리)")
    parser.add_argument("--excel", default=os.getenv("PERFUME_EXCEL"), help="엑셀 파일 경로")
    parser.add_argument("--sheet", default=os.getenv("EXCEL_SHEET", "Sheet1"), help="시트명")
    parser.add_argument("--url-col", default=os.getenv("EXCEL_URL_COLUMN", "image_url"), help="이미지 URL 컬럼명")
    parser.add_argument("--limit", type=int, default=None, help="앞에서 N개만 처리 (테스트용)")
    parser.add_argument("--offset", type=int, default=0, help="앞에서 offset 만큼 건너뛰고 시작")
    parser.add_argument("--concurrency", type=int, default=int(os.getenv("CONCURRENCY", "3")), help="동시 처리 개수")
    parser.add_argument("--results-csv", default=os.getenv("RESULTS_CSV", "rmbg_results.csv"), help="결과 CSV 경로")
    parser.add_argument("--bucket", default=os.getenv("S3_BUCKET"), help="S3 버킷명")
    parser.add_argument("--region", default=os.getenv("AWS_REGION", "ap-northeast-1"), help="S3 리전")
    parser.add_argument("--prefix", default=os.getenv("S3_PREFIX", "perfumes/rmbg/"), help="S3 업로드 prefix")
    parser.add_argument("--overwrite", action="store_true", help="이미 있으면 덮어쓰기")

    # ⬇️ 엑셀 쓰기 옵션
    parser.add_argument("--write-excel", action="store_true", help="처리 후 엑셀에 S3 URL 컬럼을 씁니다")
    parser.add_argument("--out-col", default=os.getenv("OUTPUT_URL_COLUMN", "rmbg_s3_url"), help="엑셀에 쓸 새 컬럼명")
    parser.add_argument("--out-excel", default=None, help="결과 엑셀 저장 경로(미지정 시 _with_rmbg.xlsx)")
    parser.add_argument("--excel-hyperlink", action="store_true",
                        default=(os.getenv("EXCEL_HYPERLINK", "0") == "1"),
                        help="엑셀에 HYPERLINK 수식으로 저장")

    # ⬇️ 실패건 재시도 옵션
    parser.add_argument("--retry-csv", default=None,
                        help="이 CSV(rmbg_results.csv)에서 특정 상태의 source_url만 골라 재처리")
    parser.add_argument("--only-status", nargs="*", default=["FAIL"],
                        help="--retry-csv와 함께 사용할 상태 필터 (기본: FAIL). 예: FAIL SKIP_EXISTS")

    # ⬇️ DIOR 전용 옵션
    parser.add_argument("--dior-browser", action="store_true",
                        help="DIOR 도메인은 Playwright(브라우저)로 다운로드")
    parser.add_argument("--dior-referer-default", default=os.getenv("DIOR_REFERER_DEFAULT", None),
                        help="DIOR 이미지 요청 시 기본 Referer(엑셀에 상세페이지 URL 없을 때)")
    parser.add_argument("--referer-map-csv", default=None,
                        help="CSV 경로(image_url,referer_url) - 도메인별 정확 Referer 매핑")

    args = parser.parse_args()

    hf_token = os.getenv("HF_TOKEN")
    if not hf_token:
        logger.error("환경변수 HF_TOKEN 이 필요합니다.")
        sys.exit(1)
    if not args.bucket:
        logger.error("S3 버킷을 지정하세요 (환경변수 S3_BUCKET 또는 --bucket).")
        sys.exit(1)
    if not args.excel and not args.retry_csv:
        logger.error("엑셀 경로 또는 --retry-csv 를 지정하세요.")
        sys.exit(1)

    # referer 매핑 로드
    referer_map = load_referer_map(args.referer_map_csv)

    s3 = get_s3_client(args.region)

    # 입력 로드 (평소엔 엑셀, 재시도 모드면 CSV)
    if args.retry_csv:
        urls = load_urls_from_results_csv(args.retry_csv, args.only_status)
        logger.info(f"Retry mode: {args.retry_csv}에서 상태 {args.only_status}인 {len(urls)}건 재처리")
    else:
        urls = load_urls_from_excel(args.excel, args.sheet, args.url_col)

    if args.offset:
        urls = urls[args.offset:]
    if args.limit:
        urls = urls[:args.limit]
    if not urls:
        logger.error("처리할 URL이 없습니다. (엑셀/CSV/필터 확인)")
        sys.exit(1)

    results: List[JobResult] = []
    with ThreadPoolExecutor(max_workers=args.concurrency) as ex:
        futs = [
            ex.submit(
                process_one,
                u, hf_token, s3, args.bucket, args.region, args.prefix, args.overwrite,
                args.dior_browser, args.dior_referer_default, referer_map
            ) for u in urls
        ]
        for fut in tqdm(as_completed(futs), total=len(futs), desc="Processing"):
            results.append(fut.result())

    ok = sum(1 for r in results if r.status == "OK")
    skip = sum(1 for r in results if r.status in ("SKIP_EXISTS", "SKIP_NON_IMAGE"))
    fail = sum(1 for r in results if r.status == "FAIL")
    logger.info(f"완료 요약: OK={ok}  SKIP={skip}  FAIL={fail}  TOTAL={len(results)}")

    write_results_csv(results, args.results_csv)

    # ⬇️ 엑셀 쓰기
    if args.write_excel and args.excel:
        try:
            update_excel_with_urls(
                excel_path=args.excel,
                sheet=args.sheet,
                url_col=args.url_col,
                out_col=args.out_col,
                results=results,
                out_excel=args.out_excel,
                use_hyperlink=args.excel_hyperlink,
            )
        except Exception as e:
            logger.exception(f"엑셀 업데이트 실패: {e}")
            sys.exit(1)

if __name__ == "__main__":
    main()