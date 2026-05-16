import base64
import json

def get_project_id_from_token(id_token):
    # Split the JWT into parts
    parts = id_token.split('.')
    if len(parts) != 3:
        raise ValueError("Invalid ID token")

    # Decode the payload (2nd part of JWT)
    payload = parts[1]
    # JWT uses base64url encoding
    padding = '=' * (-len(payload) % 4)  # Fix padding
    decoded_bytes = base64.urlsafe_b64decode(payload + padding)
    decoded_payload = json.loads(decoded_bytes)

    # Extract the project ID from the 'aud' claim
    project_id = decoded_payload.get('aud')
    return project_id

# Example usage
id_token = 'eyJhbGciOiJSUzI1NiIsInR5cCIgOiAiSldUIiwia2lkIiA6ICJVaEtsNTNyT29sZGhJVXBpdjA3aTdJc3NRQ1NMRGdOMUI4NFUtTG1ub2djIn0.eyJleHAiOjE3MzkzMzgwMzcsImlhdCI6MTczOTMzNjIzNywianRpIjoiZTRmMDY1MjQtZjYxZi00NTBiLWIyNmYtZDA2ZTUxNWYxNDMwIiwiaXNzIjoiaHR0cDovL2tleWNsb2FrLWNoYXRib3Q6ODA4MC9yZWFsbXMvbWFzdGVyIiwiYXVkIjoiYWNjb3VudCIsInN1YiI6IjZmNzZmZGM5LWRjN2QtNDUwYi05NzNkLTBhODk4ZDZhZmQxMyIsInR5cCI6IkJlYXJlciIsImF6cCI6ImNoYXQtY2xpZW50Iiwic2lkIjoiM2E5MTA3NjctYmU1Zi00ZTRjLTk2MGQtMzA2MzdhZmE1YzU3IiwiYWNyIjoiMSIsInJlYWxtX2FjY2VzcyI6eyJyb2xlcyI6WyJkZWZhdWx0LXJvbGVzLW1hc3RlciIsIm9mZmxpbmVfYWNjZXNzIiwidW1hX2F1dGhvcml6YXRpb24iXX0sInJlc291cmNlX2FjY2VzcyI6eyJhY2NvdW50Ijp7InJvbGVzIjpbIm1hbmFnZS1hY2NvdW50IiwibWFuYWdlLWFjY291bnQtbGlua3MiLCJ2aWV3LXByb2ZpbGUiXX19LCJzY29wZSI6Im9wZW5pZCBlbWFpbCBwcm9maWxlIiwiZW1haWxfdmVyaWZpZWQiOmZhbHNlLCJwcmVmZXJyZWRfdXNlcm5hbWUiOiJzdXBlcnVzZXIifQ.Zm_ZonpAC1jcOKrxKOQkcdNvKEm5xwZNAnqghOnNDLvQzvKtdagcAiUvp3mV1-cTnbfHrUF9BE9B2h9jVU8VkwBtBlwIv1YEophLld_1y5vr72ZpouesmqDHtc7H-rt3_ljK8QKLoNXf3Bc3v7731e9xqqJ-yk3pd5UYO9QXIu8DwDaPDlkMAZl5prn-IqWWoCnG618sj8jCPiY9xJirUEv4I2Lw85TsENeiY4MueiT5XPlp9toTmzBpx_h2aJzMPVezvKKYclOZgESP6GKIjKAD9GzPbN2w1-KwMzKupqzcNpO6RZImz3-5IJu8z1mO5DuzGAo_enL_VUh85pt1aw'
project_id = get_project_id_from_token(id_token)
print(f"Project ID from token: {project_id}")
