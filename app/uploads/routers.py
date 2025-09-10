from urllib import request
from fastapi import APIRouter, UploadFile, File, Depends, HTTPException, status
import pandas as pd
import io
from fastapi.responses import JSONResponse
from sqlalchemy.orm import Session
from app.core.database import get_db
from app.uploads.services import process_csv_upload
from app.uploads.validators import validate_csv_columns
from app.uploads.schemas import (
    UploadResponse, UploadHistoryResponse
)
from app.uploads import models
import logging
import tempfile
import os


logger = logging.getLogger(__name__)

router = APIRouter(
    tags=['Uploads'],
    prefix='/api/v1/uploads'
)


@router.post("/csv/", status_code=status.HTTP_201_CREATED, response_model=UploadResponse)
async def upload_csv(file: UploadFile = File(...), db: Session = Depends(get_db)):
    """
    Upload a CSV file, parse it, and save transactions in the database.
    """
    try:
        # client_ip = request.client.host if request.client else None
        
        file_name = file.filename
        if not file_name.endswith(".csv"):
            return JSONResponse(
                status_code=status.HTTP_400_BAD_REQUEST,
                content={"success": False, "message": "Invalid file type. Please upload a valid CSV file."}
            )
        logger.info(f"---Received file upload: {file_name}---")

        tmp_path = await save_upload_to_tempfile(file)
        await file.close()
        logger.info(f"---Saved uploaded file to temp path: {tmp_path}---")
        
        # Validate CSV columns
        df_iter = pd.read_csv(tmp_path, chunksize=1000)
        # df_header = pd.read_csv(io.StringIO(tmp_path.decode("utf-8")), nrows=0)
        first_chunk = next(df_iter) # Read first chunk to validate columns

        is_valid, missing_cols = validate_csv_columns(first_chunk)
        if not is_valid:
            return JSONResponse(
                status_code=status.HTTP_400_BAD_REQUEST,
                content={"success": False, "message": f"Missing columns: {missing_cols}"}
            )

        # Process CSV in chunks
        # df_iter = pd.read_csv(io.StringIO(tmp_path.decode("utf-8")), chunksize=1000)
        df_iter = pd.read_csv(tmp_path, chunksize=1000) # Reinitialize iterator including first chunk

        result = process_csv_upload(df_iter, file_name, db)
        logger.info(f"Uploaded file {file_name} with {result['successful_rows']} successful rows, {result['failed_rows']} failed rows")
        # os.remove(tmp_path)  # Clean up temp file

        return {
            "success": True,
            "message": "File processed successfully",
            "data": result
        }

    except pd.errors.ParserError as e:
        return JSONResponse(
            status_code=status.HTTP_400_BAD_REQUEST,
            content={"success": False, "message": f"Malformed CSV: {e}"}
        )
    except Exception as e:
        logger.error(f"---Unexpected error while processing file: {str(e)}")
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content={"success": False, "message": "An unexpected error occurred while processing the file."}
        )
    finally:
        if 'tmp_path' in locals() and os.path.exists(tmp_path):
            os.remove(tmp_path)  # Ensures temp file is removed in case of error


@router.get("/history/", response_model=list[UploadHistoryResponse])
async def get_upload_history(
    skip: int = 0,
    limit: int = 100,
    db: Session = Depends(get_db)
):
    """
    Get history of file uploads.
    """
    history = db.query(models.UploadHistory).order_by(
        models.UploadHistory.uploaded_at.desc()
    ).offset(skip).limit(limit).all()
    
    return history


async def save_upload_to_tempfile(upload_file: UploadFile) -> str:
    """
    Save an UploadFile to a temporary file without loading entire file into memory.
    Returns the path to the temporary file.
    """
    try:
        with tempfile.NamedTemporaryFile(delete=False, suffix=".csv") as tmp:
            while True:
                chunk = await upload_file.read(1024 * 1024)  # 1 MB per chunk
                if not chunk:
                    break
                tmp.write(chunk)
            tmp_path = tmp.name
        return tmp_path

    except Exception:
        # cleanup in case of partial write
        if 'tmp' in locals() and os.path.exists(tmp.name):
            os.remove(tmp.name)
        raise