import main_update_cache
import lib_settings

event = {
    'path': '/update_cache',
	"body": "{\"ids\":[774],\"date_time\":\"2023-07-31T09:41:16.781Z\",\"utc_offset\":\"+08:00\"}",
    'headers': {
        'server-auth-key' : lib_settings.UI_REST_API_HEADER['server-auth-key']
    }
}


response = main_update_cache.lambda_handler(event, None)
print(response)