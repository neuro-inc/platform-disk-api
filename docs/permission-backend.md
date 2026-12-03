# Permission backend

Disk API uses Platform Auth to verify requests and evaluate disk permissions by default.
Set the Helm value `platform.adminUrl` to an Admin API URL such as `http://platform-admin:8080/apis/admin/v1`.
Disk API then uses Admin for disk permission checks and listings.
It still verifies the caller's token with Auth.
Clear `platform.adminUrl` to restore Auth for all permission operations.
