# Copyright (c) 2022, Mentum and contributors
# For license information, please see license.txt

import frappe
from frappe.model.document import Document
from frappe import _
from frappe.permissions import get_user_permissions

import csv
import os
import re

from erpnext.controllers.website_list_for_contact import get_customers_suppliers

from temporal_table.temporal_table.use_case.import_journal_entry import import_je
from temporal_table.temporal_table.use_case.import_sales_order import import_tso


# Roles internos: no se les aplican las restricciones de portal
INTERNAL_ROLES = {"System Manager", "Accounts Manager", "Accounts User"}
PORTAL_ROLES = {"Customer", "Supplier"}

# Allowlist de extensiones por tipo de importación
ALLOWED_EXTENSIONS = {
	"qp_je": (".csv",),
	"qp_tso": (".xlsx", ".xls"),
}

# Caracteres que nunca deben aparecer en la URL del archivo
# (comillas, backslash, backtick, $, ;, |, &, <, >, control)
_FORBIDDEN_CHARS = re.compile(r"[\'\"\\`$;|&<>\x00-\x1f\x7f]")

# Columnas del CSV de Journal Entry (mismo orden que LOAD DATA en import_journal_entry.py)
JE_COLUMNS = ("id", "finance_book", "entry_type", "series", "company", "posting_date", "title",
	"total_debit", "total_credit", "name", "party_type", "party", "account",
	"debit_in_account_currency", "credit_in_account_currency")


def _portal_can_run_journal_import():
	"""Por defecto un usuario de portal registra la carga de asientos, pero no la ejecuta.
	Para permitirlo: bench --site <sitio> set-config portal_can_run_journal_import 1"""
	return bool(frappe.conf.get("portal_can_run_journal_import"))


def _is_portal_user(user=None):
	roles = set(frappe.get_roles(user or frappe.session.user))
	return bool(roles & PORTAL_ROLES) and not (roles & INTERNAL_ROLES)


class qp_Advanced_Integration(Document):

	def validate(self):

		if self.import_type == "qp_je":
			if not self.import_file:
				frappe.throw(_("Please attach file to import"))

		if self.import_file:
			self._validate_import_file()

		# TODO: evaluar a futuro para incorporar esta validación pensando en lo que se tiene en ball
		if self.import_type == "qp_je" and _is_portal_user():
			self._enforce_portal_scope()


	# ------------------------------------------------------------------
	# Validaciones de seguridad
	# ------------------------------------------------------------------

	def _validate_import_file(self):
		"""Allowlist estricta sobre import_file (bloquea CWE-78 / CWE-89 / CWE-22)."""
		url = self.import_file

		if not isinstance(url, str) or _FORBIDDEN_CHARS.search(url) or ".." in url:
			frappe.throw(_("Invalid characters in import file"))

		if not url.startswith("/private/files/"):
			frappe.throw(_("Import file must be uploaded as private"))

		extension = os.path.splitext(url)[1].lower()
		allowed = ALLOWED_EXTENSIONS.get(self.import_type)
		if not allowed or extension not in allowed:
			frappe.throw(_("Allowed extension: {0}").format(", ".join(allowed or ())))

		# Debe existir un File real, privado y, para portal, subido por el mismo usuario
		# (puede haber varios File con la misma URL si el contenido es idéntico)
		filters = {"file_url": url, "is_private": 1}
		if _is_portal_user():
			filters["owner"] = frappe.session.user

		if not frappe.db.exists("File", filters):
			frappe.throw(_("Import file not found or not uploaded by you"))


	def _enforce_portal_scope(self):
		"""Un usuario de portal solo opera sobre su cliente/proveedor y compañías permitidas."""
		user = frappe.session.user

		# 1. Solo sobre documentos propios
		if not self.is_new() and self.owner != user:
			frappe.throw(_("Not permitted"), frappe.PermissionError)

		# 2. Cliente: SIEMPRE debe quedar uno, y debe estar vinculado al Contacto del usuario
		customers, suppliers = get_customers_suppliers(self.doctype, user)
		if not self.customer and len(customers) == 1:
			self.customer = customers[0]

		if not self.customer:
			frappe.throw(_("Please select Customer"))

		if self.customer not in customers:
			frappe.throw(_("Customer not allowed"), frappe.PermissionError)

		# 3. Compañía: debe estar en sus User Permissions (fail-closed si no hay ninguna)
		allowed_companies = [p.get("doc") for p in get_user_permissions(user).get("Company", [])]
		if self.company not in allowed_companies:
			frappe.throw(_("Company not allowed for this user"), frappe.PermissionError)


	def _validate_je_file_scope(self):
		"""Para portal, valida el CONTENIDO del CSV: el campo customer del documento no lo usa
		el procedimiento almacenado; quien manda es la columna party de cada línea."""
		customers, suppliers = get_customers_suppliers(self.doctype, frappe.session.user)
		file_path = frappe.get_doc("File", {"file_url": self.import_file, "is_private": 1}).get_full_path()

		with open(file_path, "r", encoding="utf-8-sig", newline="") as fh:
			reader = csv.reader(fh, delimiter=";", quotechar='"')
			next(reader, None)  # IGNORE 1 LINES

			rows = 0
			for line_no, row in enumerate(reader, start=2):
				if not any(c.strip() for c in row):
					continue
				if len(row) != len(JE_COLUMNS):
					frappe.throw(_("Line {0}: expected {1} columns").format(line_no, len(JE_COLUMNS)))

				r = dict(zip(JE_COLUMNS, (c.strip() for c in row)))
				rows += 1

				if r["company"] != self.company or r["entry_type"] != self.journal_type:
					frappe.throw(_("Line {0}: company/entry type does not match the document").format(line_no))

				if r["party_type"] == "Customer":
					allowed = r["party"] == self.customer
				elif r["party_type"] == "Supplier":
					allowed = r["party"] in suppliers
				elif not r["party_type"] and not r["party"]:
					# Líneas sin tercero: solo cuentas explícitamente permitidas en site_config
					# "portal_je_allowed_accounts": ["1105 - Caja - EMP", ...]
					allowed = r["account"] in (frappe.conf.get("portal_je_allowed_accounts") or [])
				else:
					allowed = False

				if not allowed:
					frappe.throw(_("Line {0}: party not allowed for this user").format(line_no),
						frappe.PermissionError)

			if not rows:
				frappe.throw(_("Import file is empty"))


	# ------------------------------------------------------------------
	# Acciones
	# ------------------------------------------------------------------

	@frappe.whitelist()
	def journal_entry_import(self):

		# run_doc_method ya valida 'read'; se exige 'write' sobre ESTE documento
		self.check_permission("write")

		try:

			result_import = self.do_import()

			return "okay"


		except frappe.PermissionError:
			raise

		except Exception as error:

			frappe.log_error(message=frappe.get_traceback(), title="journal_entry_import")

			pass

		return "error"

	def do_import(self):

		# Validar que haya un adjunto
		if not self.import_file or not self.company:
			frappe.throw(_("Please attach file to import or select company"))

		# Revalidar en el momento de ejecutar (el documento pudo cambiar tras guardarse)
		self._validate_import_file()
		# TODO: evaluar a futuro para incorporar esta validación pensando en lo que se tiene en ball
		if self.import_type == "qp_je" and _is_portal_user():
			self._enforce_portal_scope()

			if not _portal_can_run_journal_import():
				frappe.throw(_("Your file was registered. An accounting user must run the import."),
					frappe.PermissionError)
			self._validate_je_file_scope()

		# Validar que haya un tipo de diario selecionado si se va a importar un Journal Entry
		if self.import_type == "qp_je" and not self.journal_type:
			frappe.throw(_("Please select Journal Type."))

		if self.status == 'Active':
			frappe.throw(_("Background job already running."))

		# validar procesos simultáneos
		simultaneous_process = frappe.db.sql("""
				Select count(*)
				from tabqp_Advanced_Integration
				WHERE status = 'Active' and import_type = 'qp_je'""")[0][0] or 0

		if simultaneous_process != 0:
			frappe.throw(_("Other background job of Journal Entry already running."))

		self.status = 'Active'
		self.save(ignore_permissions=True)
		self.reload()

		if self.import_type == "qp_je":

			frappe.enqueue(import_je, doc=self, queue='long', is_async=True, timeout=54000)

			frappe.msgprint(_('Background Job Created. Wait for the result'))

		elif self.import_type == "qp_tso":

			frappe.enqueue(import_tso, doc=self, is_async=True, timeout=54000)

		else:

			frappe.msgprint(_('Import type undefined'))

		return
