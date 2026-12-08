import unittest
from types import SimpleNamespace
from unittest.mock import patch

from fastapi import HTTPException

from shared.middleware import _redact_sensitive_log_value

from apps.auth.api.v1.endpoints.admin import (
    _password_reset_redirect_url,
    create_invitation_admin_route,
    load_admin_users_page_route,
    list_roles_route,
    revoke_invitation_admin_route,
    set_user_password_route,
    send_user_password_reset_route,
    update_user_access_v2_route,
)
from shared.auth.types import AuthorizationResult, AuthPrincipal, TenantAccessProfile


def _admin_result() -> AuthorizationResult:
    return AuthorizationResult(
        principal=AuthPrincipal(user_id="admin-user", email="admin@example.com", raw_user={}),
        access=TenantAccessProfile(
            tenant_id="tenant-1",
            tenant_slug="taaa",
            app_id="app-1",
            app_code="tradsphere",
            role="admin",
            permissions=frozenset({"tradsphere.admin", "tradsphere.viewer"}),
        ),
    )


def _super_admin_result() -> AuthorizationResult:
    return AuthorizationResult(
        principal=AuthPrincipal(user_id="super-user", email="super@example.com", raw_user={}),
        access=TenantAccessProfile(
            tenant_id="tenant-1",
            tenant_slug="taaa",
            app_id="app-1",
            app_code="tradsphere",
            role="super_admin",
            permissions=frozenset({"workspace.super_admin", "tradsphere.admin", "tradsphere.viewer"}),
        ),
    )


def _non_admin_result() -> AuthorizationResult:
    return AuthorizationResult(
        principal=AuthPrincipal(user_id="viewer-user", email="viewer@example.com", raw_user={}),
        access=TenantAccessProfile(
            tenant_id="tenant-1",
            tenant_slug="taaa",
            app_id="app-1",
            app_code="tradsphere",
            role="viewer",
            permissions=frozenset({"tradsphere.viewer"}),
        ),
    )


class AdminEndpointTests(unittest.TestCase):
    def _request(self):
        return SimpleNamespace(
            headers={
                "authorization": "Bearer token-123",
                "x-tenant-id": "taaa",
            },
            state=SimpleNamespace(),
        )

    def test_admin_routes_forbid_non_admin(self):
        request = self._request()
        with patch("apps.auth.api.v1.endpoints.admin.authorize_bearer_for_tenant_app", return_value=_non_admin_result()):
            with self.assertRaises(HTTPException) as exc:
                list_roles_route(request)
        self.assertEqual(exc.exception.status_code, 403)

    def test_admin_users_load_forbids_non_admin(self):
        request = self._request()
        with patch("apps.auth.api.v1.endpoints.admin.authorize_bearer_for_tenant_app", return_value=_non_admin_result()):
            with self.assertRaises(HTTPException) as exc:
                load_admin_users_page_route(request=request)
        self.assertEqual(exc.exception.status_code, 403)

    def test_admin_routes_forbid_tenant_admin_without_super_admin(self):
        request = self._request()
        with patch("apps.auth.api.v1.endpoints.admin.authorize_bearer_for_tenant_app", return_value=_admin_result()):
            with self.assertRaises(HTTPException) as exc:
                list_roles_route(request)
        self.assertEqual(exc.exception.status_code, 403)

    def test_admin_users_load_returns_global_payload_for_super_admin(self):
        request = self._request()
        users_payload = [
            {
                "userId": "in-scope-user",
                "email": "in-scope@example.com",
                "fullName": "In Scope",
                "status": "active",
                "role": "viewer",
                "tenantMemberships": [{"tenantId": "tenant-1", "tenantSlug": "taaa", "status": "active"}],
                "appAssignments": [{"tenantId": "tenant-1", "appId": "app-1", "appCode": "tradsphere", "role": "admin"}],
                "isSuperAdmin": False,
            },
            {
                "userId": "out-scope-user",
                "email": "out-scope@example.com",
                "fullName": "Out Scope",
                "status": "active",
                "role": "viewer",
                "tenantMemberships": [{"tenantId": "tenant-2", "tenantSlug": "tbbb", "status": "active"}],
                "appAssignments": [{"tenantId": "tenant-2", "appId": "app-2", "appCode": "fundsphere", "role": "admin"}],
                "isSuperAdmin": False,
            },
        ]
        invitations_rows = [
            {
                "id": "invite-1",
                "email": "pending.in.scope@example.com",
                "tenant_id": "tenant-1",
                "app_id": "app-1",
                "role": "viewer",
                "status": "pending",
                "token": "token-1",
                "created_at": "2026-05-13T08:00:00+00:00",
            },
            {
                "id": "invite-2",
                "email": "pending.out.scope@example.com",
                "tenant_id": "tenant-2",
                "app_id": "app-2",
                "role": "viewer",
                "status": "pending",
                "token": "token-2",
                "created_at": "2026-05-13T07:00:00+00:00",
            },
        ]

        with patch("apps.auth.api.v1.endpoints.admin.authorize_bearer_for_tenant_app", return_value=_super_admin_result()), patch(
            "apps.auth.api.v1.endpoints.admin.list_active_tenants",
            return_value=[
                {"id": "tenant-1", "slug": "taaa", "name": "Tenant A", "active": True},
                {"id": "tenant-2", "slug": "tbbb", "name": "Tenant B", "active": True},
            ],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.list_active_apps",
            return_value=[
                {"id": "app-1", "code": "tradsphere", "name": "TradSphere", "active": True},
                {"id": "app-2", "code": "fundsphere", "name": "FundSphere", "active": True},
            ],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.list_role_keys_from_store",
            return_value=["viewer", "editor", "admin"],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.list_users_with_access",
            return_value=users_payload,
        ), patch(
            "apps.auth.api.v1.endpoints.admin.list_invitations_scoped",
            return_value=invitations_rows,
        ), patch(
            "apps.auth.api.v1.endpoints.admin.list_invitation_assignments",
            side_effect=lambda invitation_id: (
                [{"tenant_id": "tenant-1", "app_id": "app-1", "role": "viewer"}]
                if invitation_id == "invite-1"
                else [{"tenant_id": "tenant-2", "app_id": "app-2", "role": "viewer"}]
            ),
        ):
            payload = load_admin_users_page_route(request=request)

        self.assertEqual(len(payload["tenants"]), 2)
        self.assertEqual(len(payload["apps"]), 2)
        self.assertEqual(len(payload["users"]), 2)
        self.assertEqual(len(payload["invitations"]), 2)
        self.assertTrue(any(item.get("key") == "admin" for item in payload["roles"]))

    def test_role_catalog_includes_super_admin_entry(self):
        request = self._request()
        with patch("apps.auth.api.v1.endpoints.admin.authorize_bearer_for_tenant_app", return_value=_super_admin_result()), patch(
            "apps.auth.api.v1.endpoints.admin.list_role_keys_from_store",
            return_value=["viewer", "editor", "admin"],
        ):
            payload = list_roles_route(request)

        role_keys = [item["key"] for item in payload["items"]]
        self.assertIn("super_admin", role_keys)
        self.assertIn("admin", payload["roles"])
        self.assertTrue(payload["superAdminSupported"])

    def test_update_user_access_multi_assignment_invalidates_permission_cache(self):
        request = self._request()
        refreshed = [
            {
                "userId": "target-user",
                "email": "target@example.com",
                "fullName": "Target User",
                "status": "active",
                "role": "admin",
                "tenantMemberships": [],
                "appAssignments": [],
            }
        ]
        with patch("apps.auth.api.v1.endpoints.admin.authorize_bearer_for_tenant_app", return_value=_super_admin_result()), patch(
            "apps.auth.api.v1.endpoints.admin.list_active_apps",
            return_value=[{"id": "app-1", "code": "tradsphere", "name": "TradSphere", "active": True}],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.list_role_keys_from_store",
            return_value=["super_admin", "viewer", "editor", "admin"],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.get_user_memberships",
            return_value=[{"tenant_id": "tenant-1", "status": "active"}],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.get_user_app_roles",
            return_value=[{"tenant_id": "tenant-1", "app_id": "app-1", "role": "viewer"}],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.is_user_super_admin",
            return_value=False,
        ), patch(
            "apps.auth.api.v1.endpoints.admin.set_tenant_user_status"
        ) as mock_set_status, patch(
            "apps.auth.api.v1.endpoints.admin.set_tenant_app_role"
        ) as mock_set_role, patch(
            "apps.auth.api.v1.endpoints.admin.remove_tenant_app_role"
        ) as mock_remove_role, patch(
            "apps.auth.api.v1.endpoints.admin.list_users_with_access",
            return_value=refreshed,
        ), patch(
            "apps.auth.api.v1.endpoints.admin.permission_cache.invalidate"
        ) as mock_invalidate:
            response = update_user_access_v2_route(
                request=request,
                user_id="target-user",
                payload={
                    "tenantMemberships": [
                        {"tenantId": "tenant-1", "status": "active"},
                        {"tenantId": "tenant-2", "status": "active"},
                    ],
                    "appAssignments": [
                        {"tenantId": "tenant-1", "appId": "app-1", "role": "admin"},
                        {"tenantId": "tenant-2", "appId": "app-1", "role": "viewer"},
                    ],
                },
            )

        self.assertEqual(mock_set_status.call_count, 1)
        self.assertEqual(mock_set_role.call_count, 2)
        mock_remove_role.assert_not_called()
        mock_invalidate.assert_called_once_with(user_id="target-user")
        self.assertTrue(response["permissionCacheInvalidated"])

    def test_update_user_access_status_only_disables_all_scoped_memberships(self):
        request = self._request()
        refreshed = [
            {
                "userId": "target-user",
                "email": "target@example.com",
                "fullName": "Target User",
                "status": "disabled",
                "role": "viewer",
                "tenantMemberships": [],
                "appAssignments": [],
            }
        ]
        scoped_memberships = [
            {"tenant_id": "tenant-1", "status": "active"},
            {"tenant_id": "tenant-2", "status": "active"},
        ]
        with patch("apps.auth.api.v1.endpoints.admin.authorize_bearer_for_tenant_app", return_value=_super_admin_result()), patch(
            "apps.auth.api.v1.endpoints.admin.list_active_apps",
            return_value=[{"id": "app-1", "code": "tradsphere", "name": "TradSphere", "active": True}],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.list_role_keys_from_store",
            return_value=["super_admin", "viewer", "editor", "admin"],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.get_user_memberships",
            return_value=scoped_memberships,
        ), patch(
            "apps.auth.api.v1.endpoints.admin.get_user_app_roles",
            return_value=[],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.is_user_super_admin",
            return_value=False,
        ), patch(
            "apps.auth.api.v1.endpoints.admin.set_tenant_user_status"
        ) as mock_set_status, patch(
            "apps.auth.api.v1.endpoints.admin.list_users_with_access",
            return_value=refreshed,
        ), patch(
            "apps.auth.api.v1.endpoints.admin.permission_cache.invalidate"
        ) as mock_invalidate, patch(
            "apps.auth.api.v1.endpoints.admin.set_auth_user_banned"
        ) as mock_set_auth_ban:
            response = update_user_access_v2_route(
                request=request,
                user_id="target-user",
                payload={"status": "disabled"},
            )

        self.assertEqual(mock_set_status.call_count, 2)
        self.assertEqual(
            sorted(call.kwargs["tenant_id"] for call in mock_set_status.call_args_list),
            ["tenant-1", "tenant-2"],
        )
        self.assertTrue(all(call.kwargs["status"] == "disabled" for call in mock_set_status.call_args_list))
        mock_set_auth_ban.assert_called_once_with(user_id="target-user", banned=True)
        mock_invalidate.assert_called_once_with(user_id="target-user")
        self.assertTrue(response["updatedAuthBan"])
        self.assertTrue(response["permissionCacheInvalidated"])

    def test_update_user_access_status_only_enables_and_unbans_for_super_admin(self):
        request = self._request()
        refreshed = [
            {
                "userId": "target-user",
                "email": "target@example.com",
                "fullName": "Target User",
                "status": "active",
                "role": "viewer",
                "tenantMemberships": [],
                "appAssignments": [],
            }
        ]
        scoped_memberships = [{"tenant_id": "tenant-1", "status": "disabled"}]
        with patch("apps.auth.api.v1.endpoints.admin.authorize_bearer_for_tenant_app", return_value=_super_admin_result()), patch(
            "apps.auth.api.v1.endpoints.admin.list_active_apps",
            return_value=[{"id": "app-1", "code": "tradsphere", "name": "TradSphere", "active": True}],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.list_role_keys_from_store",
            return_value=["super_admin", "viewer", "editor", "admin"],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.get_user_memberships",
            return_value=scoped_memberships,
        ), patch(
            "apps.auth.api.v1.endpoints.admin.get_user_app_roles",
            return_value=[],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.is_user_super_admin",
            return_value=False,
        ), patch(
            "apps.auth.api.v1.endpoints.admin.set_tenant_user_status"
        ) as mock_set_status, patch(
            "apps.auth.api.v1.endpoints.admin.list_users_with_access",
            return_value=refreshed,
        ), patch(
            "apps.auth.api.v1.endpoints.admin.permission_cache.invalidate"
        ) as mock_invalidate, patch(
            "apps.auth.api.v1.endpoints.admin.set_auth_user_banned"
        ) as mock_set_auth_ban:
            response = update_user_access_v2_route(
                request=request,
                user_id="target-user",
                payload={"status": "active"},
            )

        mock_set_status.assert_called_once_with(tenant_id="tenant-1", user_id="target-user", status="active")
        mock_set_auth_ban.assert_called_once_with(user_id="target-user", banned=False)
        mock_invalidate.assert_called_once_with(user_id="target-user")
        self.assertTrue(response["updatedAuthBan"])

    def test_update_user_access_remove_all_assignments_does_not_disable_membership(self):
        request = self._request()
        refreshed = [
            {
                "userId": "target-user",
                "email": "target@example.com",
                "fullName": "Target User",
                "status": "active",
                "role": "viewer",
                "tenantMemberships": [],
                "appAssignments": [],
            }
        ]
        with patch("apps.auth.api.v1.endpoints.admin.authorize_bearer_for_tenant_app", return_value=_super_admin_result()), patch(
            "apps.auth.api.v1.endpoints.admin.list_active_apps",
            return_value=[{"id": "app-1", "code": "tradsphere", "name": "TradSphere", "active": True}],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.list_role_keys_from_store",
            return_value=["super_admin", "viewer", "editor", "admin"],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.get_user_memberships",
            return_value=[{"tenant_id": "tenant-1", "status": "active"}],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.get_user_app_roles",
            return_value=[{"tenant_id": "tenant-1", "app_id": "app-1", "role": "viewer"}],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.is_user_super_admin",
            return_value=False,
        ), patch(
            "apps.auth.api.v1.endpoints.admin.remove_tenant_app_role"
        ) as mock_remove_role, patch(
            "apps.auth.api.v1.endpoints.admin.set_tenant_user_status"
        ) as mock_set_status, patch(
            "apps.auth.api.v1.endpoints.admin.set_auth_user_banned"
        ) as mock_set_auth_ban, patch(
            "apps.auth.api.v1.endpoints.admin.list_users_with_access",
            return_value=refreshed,
        ), patch(
            "apps.auth.api.v1.endpoints.admin.permission_cache.invalidate"
        ) as mock_invalidate:
            response = update_user_access_v2_route(
                request=request,
                user_id="target-user",
                payload={"appAssignments": []},
            )

        mock_remove_role.assert_called_once_with(tenant_id="tenant-1", user_id="target-user", app_id="app-1")
        mock_set_status.assert_not_called()
        mock_set_auth_ban.assert_not_called()
        mock_invalidate.assert_called_once_with(user_id="target-user")
        self.assertTrue(response["updatedMembershipOrRole"])

    def test_update_user_access_allows_self_access_change_for_super_admin(self):
        request = self._request()
        refreshed = [
            {
                "userId": "super-user",
                "email": "super@example.com",
                "fullName": "Workspace Super",
                "status": "active",
                "role": "super_admin",
                "tenantMemberships": [{"tenant_id": "tenant-1", "status": "active"}],
                "appAssignments": [{"tenant_id": "tenant-1", "app_id": "app-1", "role": "viewer"}],
                "isSuperAdmin": True,
            }
        ]
        with patch("apps.auth.api.v1.endpoints.admin.authorize_bearer_for_tenant_app", return_value=_super_admin_result()), patch(
            "apps.auth.api.v1.endpoints.admin.list_active_apps",
            return_value=[{"id": "app-1", "code": "tradsphere", "name": "TradSphere", "active": True}],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.list_role_keys_from_store",
            return_value=["super_admin", "viewer", "editor", "admin"],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.get_user_memberships",
            return_value=[{"tenant_id": "tenant-1", "status": "active"}],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.get_user_app_roles",
            return_value=[{"tenant_id": "tenant-1", "app_id": "app-1", "role": "viewer"}],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.is_user_super_admin",
            return_value=True,
        ), patch(
            "apps.auth.api.v1.endpoints.admin.set_tenant_user_status"
        ) as mock_set_status, patch(
            "apps.auth.api.v1.endpoints.admin.set_tenant_app_role"
        ) as mock_set_role, patch(
            "apps.auth.api.v1.endpoints.admin.remove_tenant_app_role"
        ) as mock_remove_role, patch(
            "apps.auth.api.v1.endpoints.admin.list_users_with_access",
            return_value=refreshed,
        ), patch(
            "apps.auth.api.v1.endpoints.admin.permission_cache.invalidate"
        ) as mock_invalidate:
            response = update_user_access_v2_route(
                request=request,
                user_id="super-user",
                payload={
                    "appAssignments": [{"tenantId": "tenant-1", "appId": "app-1", "role": "admin"}],
                },
            )

        mock_set_status.assert_not_called()
        mock_set_role.assert_called_once_with(tenant_id="tenant-1", user_id="super-user", app_id="app-1", role="admin")
        mock_remove_role.assert_not_called()
        mock_invalidate.assert_called_once_with(user_id="super-user")
        self.assertTrue(response["permissionCacheInvalidated"])

    def test_update_user_access_forbids_non_super_cross_tenant_scope(self):
        request = self._request()
        with patch("apps.auth.api.v1.endpoints.admin.authorize_bearer_for_tenant_app", return_value=_admin_result()), patch(
            "apps.auth.api.v1.endpoints.admin.list_active_apps",
            return_value=[{"id": "app-1", "code": "tradsphere", "name": "TradSphere", "active": True}],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.list_role_keys_from_store",
            return_value=["viewer", "editor", "admin"],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.is_user_super_admin",
            return_value=False,
        ):
            with self.assertRaises(HTTPException) as exc:
                update_user_access_v2_route(
                    request=request,
                    user_id="target-user",
                    payload={
                        "tenantMemberships": [{"tenantId": "tenant-2", "status": "active"}],
                        "appAssignments": [{"tenantId": "tenant-2", "appId": "app-1", "role": "viewer"}],
                    },
                )

        self.assertEqual(exc.exception.status_code, 403)

    def test_update_user_access_super_admin_target_allowed_for_super_admin_actor(self):
        request = self._request()
        refreshed = [
            {
                "userId": "target-super-admin",
                "email": "target.super@example.com",
                "fullName": "Target Super",
                "status": "active",
                "role": "super_admin",
                "tenantMemberships": [],
                "appAssignments": [],
                "isSuperAdmin": True,
            }
        ]
        with patch("apps.auth.api.v1.endpoints.admin.authorize_bearer_for_tenant_app", return_value=_super_admin_result()), patch(
            "apps.auth.api.v1.endpoints.admin.list_active_apps",
            return_value=[{"id": "app-1", "code": "tradsphere", "name": "TradSphere", "active": True}],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.list_role_keys_from_store",
            return_value=["super_admin", "viewer", "editor", "admin"],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.get_user_memberships",
            return_value=[{"tenant_id": "tenant-1", "status": "active"}],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.get_user_app_roles",
            return_value=[{"tenant_id": "tenant-1", "app_id": "app-1", "role": "viewer"}],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.is_user_super_admin",
            return_value=True,
        ), patch(
            "apps.auth.api.v1.endpoints.admin.set_tenant_user_status"
        ) as mock_set_status, patch(
            "apps.auth.api.v1.endpoints.admin.set_tenant_app_role"
        ) as mock_set_role, patch(
            "apps.auth.api.v1.endpoints.admin.remove_tenant_app_role"
        ) as mock_remove_role, patch(
            "apps.auth.api.v1.endpoints.admin.list_users_with_access",
            return_value=refreshed,
        ), patch(
            "apps.auth.api.v1.endpoints.admin.permission_cache.invalidate"
        ) as mock_invalidate:
            response = update_user_access_v2_route(
                request=request,
                user_id="target-super-admin",
                payload={
                    "tenantMemberships": [
                        {"tenantId": "tenant-1", "status": "active"},
                    ],
                    "appAssignments": [
                        {"tenantId": "tenant-1", "appId": "app-1", "role": "admin"},
                    ],
                },
            )

        mock_set_status.assert_not_called()
        mock_set_role.assert_called_once()
        mock_remove_role.assert_not_called()
        mock_invalidate.assert_called_once_with(user_id="target-super-admin")
        self.assertTrue(response["permissionCacheInvalidated"])

    def test_update_user_access_super_admin_target_forbidden_for_non_super_actor(self):
        request = self._request()
        with patch("apps.auth.api.v1.endpoints.admin.authorize_bearer_for_tenant_app", return_value=_admin_result()), patch(
            "apps.auth.api.v1.endpoints.admin.is_user_super_admin",
            return_value=True,
        ):
            with self.assertRaises(HTTPException) as exc:
                update_user_access_v2_route(
                    request=request,
                    user_id="target-super-admin",
                    payload={
                        "appAssignments": [{"tenantId": "tenant-1", "appId": "app-1", "role": "viewer"}],
                    },
                )

        self.assertEqual(exc.exception.status_code, 403)

    def test_admin_invite_create_and_revoke(self):
        request = self._request()

        with patch("apps.auth.api.v1.endpoints.admin.authorize_bearer_for_tenant_app", return_value=_super_admin_result()), patch(
            "apps.auth.api.v1.endpoints.admin.list_role_keys_from_store",
            return_value=["super_admin", "viewer", "editor", "admin"],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.list_active_tenants",
            return_value=[
                {"id": "tenant-1", "slug": "taaa", "name": "Tenant A", "active": True},
                {"id": "tenant-2", "slug": "tbbb", "name": "Tenant B", "active": True},
            ],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.list_active_apps",
            return_value=[{"id": "app-1", "code": "tradsphere", "name": "TradSphere", "active": True}],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.create_invitation",
            return_value={
                "id": "invite-1",
                "token": "token-1",
                "email": "new.user@example.com",
                "role": "viewer",
                "status": "pending",
                "expires_at": "2026-05-13T08:00:00+00:00",
            },
        ) as mock_create:
            with patch("apps.auth.api.v1.endpoints.admin.insert_invitation_assignments") as mock_insert_assignments:
                create_response = create_invitation_admin_route(
                    request=request,
                    payload={
                        "email": "new.user@example.com",
                        "tenantIds": ["tenant-1", "tenant-2"],
                        "appIds": ["app-1"],
                        "role": "viewer",
                        "expirationHours": 72,
                    },
                )

        self.assertEqual(create_response["count"], 2)
        self.assertEqual(mock_create.call_count, 1)
        mock_insert_assignments.assert_called_once()

        with patch("apps.auth.api.v1.endpoints.admin.authorize_bearer_for_tenant_app", return_value=_super_admin_result()), patch(
            "apps.auth.api.v1.endpoints.admin.get_invitation_by_id",
            return_value={"id": "invite-1", "tenant_id": "tenant-1", "app_id": "app-1"},
        ), patch(
            "apps.auth.api.v1.endpoints.admin.list_invitation_assignments",
            return_value=[],
        ), patch("apps.auth.api.v1.endpoints.admin.patch_invitation_status") as mock_patch:
            revoke_response = revoke_invitation_admin_route(request=request, invitation_id="invite-1")

        mock_patch.assert_called_once_with(invitation_id="invite-1", status="revoked")
        self.assertEqual(revoke_response, {"status": "revoked", "id": "invite-1"})

    def test_send_password_reset_super_admin_allowed(self):
        request = self._request()
        with patch("apps.auth.api.v1.endpoints.admin.authorize_bearer_for_tenant_app", return_value=_super_admin_result()), patch(
            "apps.auth.api.v1.endpoints.admin.list_users_with_access",
            return_value=[
                {
                    "userId": "target-user",
                    "email": "target@example.com",
                    "tenantMemberships": [{"tenantId": "tenant-1", "status": "active"}],
                    "appAssignments": [{"tenantId": "tenant-1", "appId": "app-1", "role": "viewer"}],
                }
            ],
        ), patch(
            "apps.auth.api.v1.endpoints.admin.send_password_reset_for_user",
            return_value="target@example.com",
        ) as mock_send_reset:
            response = send_user_password_reset_route(request=request, user_id="target-user")

        mock_send_reset.assert_called_once()
        self.assertEqual(response["userId"], "target-user")
        self.assertEqual(response["status"], "sent")
        self.assertEqual(response["delivery"], "supabase_recovery_email")
        self.assertNotIn("password", response)
        self.assertNotIn("token", response)

    def test_send_password_reset_forbids_non_admin(self):
        request = self._request()
        with patch("apps.auth.api.v1.endpoints.admin.authorize_bearer_for_tenant_app", return_value=_non_admin_result()):
            with self.assertRaises(HTTPException) as exc:
                send_user_password_reset_route(request=request, user_id="target-user")
        self.assertEqual(exc.exception.status_code, 403)

    def test_send_password_reset_forbids_non_super_admin_actor(self):
        request = self._request()
        with patch("apps.auth.api.v1.endpoints.admin.authorize_bearer_for_tenant_app", return_value=_admin_result()):
            with self.assertRaises(HTTPException) as exc:
                send_user_password_reset_route(request=request, user_id="target-user")

        self.assertEqual(exc.exception.status_code, 403)

    def test_set_password_super_admin_allowed_without_returning_password(self):
        request = self._request()
        with patch("apps.auth.api.v1.endpoints.admin.authorize_bearer_for_tenant_app", return_value=_super_admin_result()), patch(
            "apps.auth.api.v1.endpoints.admin._list_users_payload",
            return_value={"items": [{"userId": "target-user", "email": "target@example.com"}]},
        ), patch(
            "apps.auth.api.v1.endpoints.admin.set_password_for_user",
        ) as mock_set_password:
            response = set_user_password_route(
                request=request,
                user_id="target-user",
                payload={"password": "TempPass2026!"},
            )

        mock_set_password.assert_called_once_with(user_id="target-user", password="TempPass2026!")
        self.assertEqual(response["userId"], "target-user")
        self.assertEqual(response["status"], "updated")
        self.assertEqual(response["delivery"], "admin_set_password")
        self.assertNotIn("password", response)

    def test_set_password_rejects_weak_password(self):
        request = self._request()
        with patch("apps.auth.api.v1.endpoints.admin.authorize_bearer_for_tenant_app", return_value=_super_admin_result()), patch(
            "apps.auth.api.v1.endpoints.admin._list_users_payload",
            return_value={"items": [{"userId": "target-user"}]},
        ), patch("apps.auth.api.v1.endpoints.admin.set_password_for_user") as mock_set_password:
            with self.assertRaises(HTTPException) as exc:
                set_user_password_route(
                    request=request,
                    user_id="target-user",
                    payload={"password": "short"},
                )

        self.assertEqual(exc.exception.status_code, 400)
        mock_set_password.assert_not_called()

    def test_sensitive_password_values_are_redacted_from_log_payloads(self):
        payload = {
            "password": "TempPass2026!",
            "nested": [{"confirm_password": "TempPass2026!"}],
            "safe": "visible",
        }
        self.assertEqual(
            _redact_sensitive_log_value(payload),
            {
                "password": "[REDACTED]",
                "nested": [{"confirm_password": "[REDACTED]"}],
                "safe": "visible",
            },
        )

    def test_password_reset_redirect_url_uses_host_from_auth_invite_base(self):
        request = SimpleNamespace(
            headers={"origin": "http://localhost:3000"},
            url=SimpleNamespace(scheme="http", netloc="localhost:8000"),
        )
        with patch("apps.auth.api.v1.endpoints.admin.get_invite_base_url", return_value="http://localhost:8000/auth/invite"):
            redirect_to = _password_reset_redirect_url(request)
        self.assertEqual(redirect_to, "http://127.0.0.1:8000/auth/update-password")

    def test_password_reset_redirect_url_falls_back_to_origin_header(self):
        request = SimpleNamespace(
            headers={"origin": "http://localhost:5173"},
            url=SimpleNamespace(scheme="http", netloc="localhost:8000"),
        )
        with patch("apps.auth.api.v1.endpoints.admin.get_invite_base_url", return_value=""):
            redirect_to = _password_reset_redirect_url(request)
        self.assertEqual(redirect_to, "http://127.0.0.1:5173/auth/update-password")


if __name__ == "__main__":
    unittest.main()
