from io import BytesIO
import joblib
import boto3

def load_model_from_s3(bucket_name, model_name):
    """
    https://stackoverflow.com/questions/48964181/how-to-load-a-pickle-file-from-s3-to-use-in-aws-lambda
    """
    
    s3_resource = boto3.resource('s3')

    with BytesIO() as data:
        s3_resource.Bucket(bucket_name).download_fileobj(model_name, data)
        data.seek(0)    # move back to the beginning after writing
        model = joblib.load(data)
    return model