import gzip
import shutil
import tarfile
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import polars as pl
import requests

from opensky_fetch.constants import PUBLIC_DIR, SUBSET_REQUIRED, OPENSKY_PUBLIC_URL, SCHEMA_OVERRIDES
from opensky_fetch.common import get_region_string, construct_parquet_filename

def url_for_datetime(dt: datetime) -> tuple[str, str]:
    """
    Generates the location of the dataset on the OpenSky Network server, based on the datetime.
    """
    cutoff = datetime(2020, 5, 25)
    dt = dt.replace(tzinfo=None)

    date_str = dt.strftime("%Y-%m-%d")
    hour_str = dt.strftime("%H")

    if dt < cutoff:
        infix = f".{date_str}"
    else:
        infix = f"{date_str}"

    filename_base = f"states_{date_str}-{hour_str}.csv"
    tar_filename = f"{filename_base}.tar"
    gz_filename = f"{filename_base}.gz"
    postfix_tar = f"{hour_str}/{tar_filename}"
    postfix_gz = f"{hour_str}/{gz_filename}"

    return f"{OPENSKY_PUBLIC_URL}/{infix}/{postfix_tar}", f"{OPENSKY_PUBLIC_URL}/{infix}/{postfix_gz}"

def download_file(url: str, dest_path: Path) -> bool:
    """
    Downloads a file from a URL to a destination path using requests.
    Returns True if successful, False otherwise.
    """
    print(f"Downloading {url}...")
    try:
        with requests.get(url, stream=True) as r:
            r.raise_for_status()
            with open(dest_path, "wb") as f:
                for chunk in r.iter_content(chunk_size=8192):
                    f.write(chunk)
        return True
    except requests.exceptions.HTTPError as e:
        if e.response.status_code == 404:
            print("  Not found (404).")
        else:
            print(f"  HTTP Error: {e}")
        if dest_path.exists():
            dest_path.unlink()
        return False
    except Exception as e:
        print(f"  Error downloading: {e}")
        if dest_path.exists():
            dest_path.unlink()
        return False

def extract_to_csv(archive_path: Path, output_dir: Path) -> Path | None:
    """
    Extracts a csv from a .tar or .gz archive.
    Returns the path to the extracted .csv file, or None if failed.
    """
    try:
        if archive_path.name.endswith(".tar"):
            with tarfile.open(archive_path, "r:") as tar:
                gz_member = None
                for member in tar.getmembers():
                    if member.name.endswith(".csv.gz"):
                        gz_member = member
                        break
                if not gz_member:
                    return None
                
                tar.extract(gz_member, path=output_dir, filter="data")
                extracted_gz_path = output_dir / gz_member.name
                
                # Now decompress the gz
                csv_name = archive_path.name.replace(".tar", ".csv")
                csv_path = output_dir / csv_name
                with gzip.open(extracted_gz_path, "rb") as f_in:
                    with open(csv_path, "wb") as f_out:
                        shutil.copyfileobj(f_in, f_out)
                
                # Cleanup intermediate gz
                extracted_gz_path.unlink()
                return csv_path

        elif archive_path.name.endswith(".gz"):
            csv_name = archive_path.name.replace(".gz", "")
            csv_path = output_dir / csv_name
            with gzip.open(archive_path, "rb") as f_in:
                with open(csv_path, "wb") as f_out:
                    shutil.copyfileobj(f_in, f_out)
            return csv_path
            
    except Exception as e:
        print(f"  Error extracting {archive_path.name}: {e}")
        return None
    return None

def fetch_public_period(
    start_dt: datetime,
    end_dt: datetime,
    output_dir: Path = PUBLIC_DIR,
    bbox: tuple[float, float, float, float] | None = None,
    force: bool = False,
) -> Path | None:
    """
    Fetches public OpenSky data for a period, cleans it, and exports to Parquet.
    Uses a temporary directory for intermediate files.
    """
    if start_dt.tzinfo != timezone.utc:
        start_dt = start_dt.astimezone(timezone.utc)
        print(f"Warning: start_dt is not in UTC timezone. Converted to UTC ({start_dt}).")
    if end_dt.tzinfo != timezone.utc:
        end_dt = end_dt.astimezone(timezone.utc)
        print(f"Warning: end_dt is not in UTC timezone. Converted to UTC ({end_dt}).")
        
    
    # Construct Output Filename
    output_dir.mkdir(parents=True, exist_ok=True)

    region_str = get_region_string(bbox)

    filename = construct_parquet_filename("public", region_str, start_dt, end_dt)
    output_path = output_dir / filename

    if output_path.exists() and not force:
        print(f"Output file {output_path} already exists. Skipping.")
        return output_path

    print(f"Starting fetch for {start_dt} to {end_dt} -> {output_path}")

    with tempfile.TemporaryDirectory(prefix='opensky_public') as temp_dir_str:
        temp_dir = Path(temp_dir_str)
        
        # 1. Download & Extract Loop
        current = start_dt
        csv_files = []
        while current < end_dt:
            tar_url, gz_url = url_for_datetime(current)
            
            # Try tar first
            tar_name = Path(tar_url).name
            temp_tar = temp_dir / tar_name
            
            success = False
            if download_file(tar_url, temp_tar):
                file_path = extract_to_csv(temp_tar, temp_dir)
                if file_path is not None:
                    csv_files.append(file_path)
                    success = True
                temp_tar.unlink() # cleanup archive
            
            # If tar failed/not found, try gz
            if not success:
                gz_name = Path(gz_url).name
                temp_gz = temp_dir / gz_name
                if download_file(gz_url, temp_gz):
                    file_path = extract_to_csv(temp_gz, temp_dir)
                    if file_path is not None:
                        csv_files.append(file_path)
                        success = True
                    temp_gz.unlink() # cleanup archive
            
            current += timedelta(hours=1)
            
        if len(csv_files) == 0:
            print("No files were successfully downloaded for this period.")
            return None

        # 2. Process with Polars
        print(f"Processing {len(csv_files)} CSV files...")
        
        try:
            # Create LazyFrame
            lf = pl.concat(
                [pl.read_csv(f, schema_overrides=SCHEMA_OVERRIDES) for f in csv_files]
            )
            
            print(f"Initial row count: {lf.height}")
            # Clean
            lf = lf.drop_nulls(subset=SUBSET_REQUIRED)
            
            # Spatial Filter
            if bbox is not None:
                lf = lf.drop_nulls(subset=['lat', 'lon']).drop_nans(subset=['lat', 'lon'])
                print(f"Row count after dropping nulls for spatial filter: {lf.height}")
                la_min, lo_min, la_max, lo_max = bbox
                lf = lf.filter(
                    (pl.col('lat') >= la_min) & (pl.col('lat') <= la_max) & 
                    (pl.col('lon') >= lo_min) & (pl.col('lon') <= lo_max)
                )
                print(f"Row count after spatial filter: {lf.height}")
            
            start_ts = int(start_dt.timestamp())
            end_ts = int(end_dt.timestamp())
            lf = lf.filter(
                (pl.col("time") >= start_ts)
                & (pl.col("time") < end_ts)
            )
            
            # Sort
            lf = lf.sort("time")
            
            # Export
            print(f"Writing parquet to {output_path}...")
            lf.write_parquet(output_path, compression="snappy", statistics=True)
            print("Done.")
            return output_path
            
        except Exception as e:
            print(f"Error during processing: {e}")