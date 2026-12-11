import os


SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = "sqlite:////app/superset_home/superset.db"
ROW_LIMIT = 5000
WTF_CSRF_ENABLED = True
SESSION_COOKIE_HTTPONLY = True
SESSION_COOKIE_SAMESITE = "Lax"
# Expose the role/user REST API so bootstrap_dashboard.py can apply RBAC
# (least-privilege dataset access role and analyst account) as code.
FAB_ADD_SECURITY_API = True
# Self-registration stays disabled: accounts are created by the administrator.
AUTH_USER_REGISTRATION = False
FEATURE_FLAGS = {
    "DASHBOARD_NATIVE_FILTERS": True,
    "ENABLE_TEMPLATE_PROCESSING": False,
}
