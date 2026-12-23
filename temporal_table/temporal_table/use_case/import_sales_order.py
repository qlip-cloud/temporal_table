import frappe
from frappe import _
import datetime

from frappe.utils import now, flt, getdate
from frappe.utils.xlsxutils import (
	read_xlsx_file_from_attached_file,
	read_xls_file_from_attached_file,
)


from erpnext.controllers.website_list_for_contact import get_customers_suppliers


def import_tso(doc):

	print("import_tso----------->", now)

	
	v_start_date = now()
	v_error = False
	error_info = ''
	
	
	try:

		load_tmp_sales_order(doc)

		load_sales_order(doc) 

	except Exception as error:

		frappe.db.rollback()

		v_error = True

		frappe.log_error(message= str(error), title="import_tso:{}".format(doc.name))
		# frappe.log_error(message=frappe.get_traceback(), title="import_tso:{}".format(doc.name))

		pass

	try:

		doc.append('import_list', {
				"status": "Failed" if v_error else "Completed",
				"start_date": v_start_date,
				"result_message": "View ERP Log or worker Log" if v_error else "Successful",
				"finish_date": now()
			})
		doc.status = "Failed" if v_error else "Completed"
		doc.save(ignore_permissions=True)

	except Exception as error:

		frappe.log_error(message=frappe.get_traceback(), title="import_tso_result")

		pass

	return


def load_tmp_sales_order(doc):

	indx = 17
	data = []

	frappe.db.sql("delete from `tabqp_tmp_sales_orders` where origin_process = %(origin_process)s",
		{"origin_process": doc.name})

	up_file = frappe.get_doc("File", {"file_url": doc.import_file})
	parts = up_file.get_extension()
	extension = parts[1]
	content = up_file.get_content()
	extension = extension.lstrip(".")

	if extension == "xlsx":
		data = read_xlsx_file_from_attached_file(fcontent=content)
	elif extension == "xls":
		data = read_xls_file_from_attached_file(content)

	row_header = data[0][indx:]
	content_list = data[1:]

	for i in range(len(row_header)):
		for row_item in content_list:

			if row_item[5] and row_item[i+indx] and int(row_item[i+indx]) > 0:
				# se salta descripción del producto (indx - 12)
				obj_data = {
					"company": doc.company if row_item[indx-17] == "None" or row_item[indx-17] == None else row_item[indx-17],
					"customer": None if row_item[indx-16] == "None" or row_item[indx-16] == None else row_item[indx-16],
					"store": None if row_item[indx-15] == "None" or row_item[indx-15] == None else row_item[indx-15],
					"product": None if row_item[indx-14] == "None" or row_item[indx-14] == None else row_item[indx-14],
					"item_type": None if row_item[indx-13] == "None" or row_item[indx-13] == None else row_item[indx-13],
					"category": None if row_item[indx-11] == "None" or row_item[indx-11] == None else row_item[indx-11],
					"uom": None if row_item[indx-10] == "None" or row_item[indx-10] == None else row_item[indx-10],
					"price": None if row_item[indx-9] == "None" or row_item[indx-9] == None else row_item[indx-9],
					"empty_price": 1 if row_item[indx-9] == "None" or row_item[indx-9] == None else 0,
					"discount": None if row_item[indx-8] == "None" or row_item[indx-8] == None else row_item[indx-8],
					"currency": None if row_item[indx-7] == "None" or row_item[indx-7] == None else row_item[indx-7],
					"shipping_address": None if row_item[indx-6] == "None" or row_item[indx-6] == None else row_item[indx-6],
					"reference_1": None if row_item[indx-5] == "None" or row_item[indx-5] == None else row_item[indx-5],
					"new_reference_1": None if row_item[indx-4] == "None" or row_item[indx-4] == None else row_item[indx-4],
					"reference_2": "" if row_item[indx-3] == "None" or row_item[indx-3] == None else row_item[indx-3],
					"new_reference_2": "" if row_item[indx-2] == "None" or row_item[indx-2] == None else row_item[indx-2],
					"reference_3": "" if row_item[indx-1] == "None" or row_item[indx-1] == None else row_item[indx-1],
					"year_week": row_header[i],
					"product_qty": row_item[i+indx],
					"origin_process": doc.name,
					"doctype": "qp_tmp_sales_orders"
				}

				temp_sale_order =  frappe.get_doc(obj_data)

				temp_sale_order.insert(ignore_permissions=True)


def load_sales_order(doc):

	validation_result, validation_msg = validate_so2save(doc.name, doc.company)

	if validation_result:

		raise Exception("Validation of required fields: {}".format(validation_msg))

	# Se asume que es un archivo por cliente
	# Si no hay registrado un cliente se toma el cliente seleccionado por el usuario tomado del doc advanced
	item_customer = __get_item_customer(doc.name, doc.customer, doc.company)

	# Vulnerabilidad #4: la dirección de envío debe pertenecer al cliente de la orden
	if __shipping_address_not_of_customer(doc.name, item_customer):

		raise Exception("Shipping address does not belong to the customer: {}".format(doc.name))

	# Se agrega validación para evitar ediciones rebuscadas que puedan generar duplicación de ordenes
	if is_inconsistent(doc.name):

		raise Exception("The document may generate inconsistency, edits in references may generate duplication: {}".format(doc.name))

	# Se agrega validación para garantizar que hay un único SO para cada cabecera
	if is_duplicated(doc.name, item_customer):

		raise Exception("Sales Order duplicated in document: {}".format(doc.name))

	data = get_headers(doc.name)

	# Listar los sales order a modificar antes de empezar el proceso
	set_sales_order_upd(item_customer, data)

	for so_header in data:

		updt_new_rec = __check_new_order_with_update(doc.name, item_customer, so_header)

		if updt_new_rec:

			raise Exception("New sales orders with edits in references. Process: {}".format(doc.name))

	# Se agrega validación porque no se permite cambiar la moneda a ordenes de venta ya creadas
	# NOTA: Al permitir para la misma semana diferentes monedas, no hay manera de detectar cual es la orden a comparar
	# res_cur, message_cur = is_other_currency(doc.name, item_customer)
	# if res_cur:

	# 	raise Exception("Sales Order with other currency: {}".format(message_cur))

	for so_header in data:

		delivery_date = __transform_year_week(so_header.get('year_week'))

		item_data = get_details(doc.name, so_header)

		order_items = []

		prod_type = ""

		item_currency = ""

		item_shipping_address = ""

		list_price_header = ""

		for item in item_data:

			if not item_currency:

				item_currency = item.get("currency") or ""
			
			if not item_shipping_address:

				item_shipping_address = item.get("shipping_address") or ""

			if not list_price_header:

				list_price_header = get_list_price(so_header.get('company'), item.get('product'))

			prod_id = item.get('product')

			prod_type = item.get('item_type') or ""

			prod_name = frappe.db.get_value("Item", prod_id, "item_name")

			prod_uom = frappe.db.get_value("Item", prod_id, "stock_uom")
			prod_uom = item.get('uom') or prod_uom

			uom_from_list = __get_uom_from_list(prod_id, prod_uom)
			item_uom_conv = uom_from_list and uom_from_list[0]['conversion_factor'] or 1

			company_abbr = frappe.db.get_value("Company", so_header.get('company'), "abbr")

			item_disc = item.get('discount') or 0

			# Tomar el precio de la lista de precio por defecto del producto en caso de no existir en el archivo
			# Detectar cuando está en blanco y cuando el precio es cero
			if str(item.get('empty_price')) == "0":
				item_amount = item.get('price')
			else:
				price_list = get_list_price(so_header.get('company'), item.get('product'))
				price_list = price_list or list_price_header
				price_list = price_list or frappe.db.get_single_value("Selling Settings", "selling_price_list")

				price_default = frappe.get_list('Item Price', filters={'item_code': prod_id, 'price_list': price_list}, fields=['price_list_rate'])
				price_default = price_default and price_default[0]['price_list_rate'] or 0
				item_amount = price_default

			data_so = {
				"item_code": prod_id,
				"item_name": prod_name,
				"description": 'PROD: {0} - CAT: {1}'.format(prod_id, so_header.get('category')),
				"rate": flt(item_amount) - (flt(item_amount) * flt(item_disc)/100),
				"qty": item.get('product_qty'),
				"stock_uom": prod_uom,
				"price_list_rate": item_amount,
				"margin_type": 'Percentage',
				"discount_percentage": item.get('discount'),
				"discount_amount": flt(item_amount) * flt(item_disc)/100,
				"conversion_factor": item_uom_conv,
				"delivery_date": delivery_date,
				"qp_item_type": prod_type
			}

			if item.get('store'):

				data_so['warehouse'] = "{} - {}".format(item.get('store'), company_abbr)

			order_items.append(data_so)

		# Verificar si existe para actualizar en lugar de insertar
		rec_so = so_header.get('rec_so')

		if rec_so:
			#Update

			so_obj = frappe.get_doc('Sales Order', rec_so)

			so_obj.items = []

			for item_so in order_items:
				so_obj.append("items", item_so)

			if item_shipping_address:

				so_obj.shipping_address_name = item_shipping_address

			# Actualizar reference_1/reference_2 si aplica
			so_obj.qp_reference1_old = so_obj.qp_reference1
			so_obj.qp_reference2_old = so_obj.qp_reference2

			upd_reference_1, upd_reference_2 = __get_new_reference(doc.name, so_header)

			if upd_reference_1 and so_obj.qp_reference1 != upd_reference_1:
				so_obj.qp_reference1 = upd_reference_1

			if 	upd_reference_2 and so_obj.qp_reference2 != upd_reference_2:
				so_obj.qp_reference2 = upd_reference_2

			# Guardar historial de cambios del proceso
			historial_obj = prepare_process_history(so_obj.qp_origin_process)

			so_obj.append('process_history', historial_obj)

			so_obj.qp_origin_process = doc.name

			if so_obj.qp_gp_status == 'sent':

				so_obj.qp_gp_status = 'updated'

			so_obj.is_updated = '1'

			so_obj.save(ignore_permissions=True)

		else:
			# Insert

			obj_data = {
				"company": so_header.get('company'),
				"customer": item_customer,
				"delivery_date": delivery_date,
				"qp_year_week": so_header.get('year_week'),
				"qp_reference1": so_header.get('reference_1'),
				"qp_reference1_old": so_header.get('reference_1'),
				"qp_reference2": so_header.get('reference_2'),
				"qp_reference2_old": so_header.get('reference_2'),
				"qp_reference3": item.get('reference_3'),
				"qp_category": so_header.get('category'),
				"qp_origin_process": doc.name,
				"is_updated": '0',
				"items": order_items,
				"doctype": "Sales Order"
			}

			if item_currency:

				obj_data['currency'] = item_currency

			if item_shipping_address:

				obj_data['shipping_address_name'] = item_shipping_address

			if list_price_header:

				obj_data['selling_list_price'] = list_price_header

			sale_order = frappe.get_doc(obj_data)

			sale_order.insert(ignore_permissions=True)


def validate_so2save(doc_name, doc_company):

	msg_res = ""

	# Validar campos

	if __multiple_companies(doc_name, doc_company):

		msg_res += _("There are multiple companies in the file and/or it does not correspond to the selected company<br>\n")

	if __products_belong_to_company(doc_name):

		msg_res += _("There are products that do not belong to the company<br>\n")

	if __store_belong_to_company(doc_name, doc_company):

		msg_res += _("There are stores that do not belong to the company<br>\n")

	#if __group_by_currency(doc_name):

		#msg_res += _("There is different currency for a document or there is no currency<br>\n")

	if __group_by_shipping_address(doc_name):

		msg_res += _("There is different shipping address for a document or there is no shipping address<br>\n")

	if __group_by_new_references(doc_name):

		msg_res += _("There is different New reference 1 and/or New reference 2 for a document<br>\n")

	# Validar year_week
	if __get_invalid_week_number(doc_name):

		msg_res += _("There is an invalid week number<br>\n")

	# Vulnerabilidad #7: validar rango de descuento y precio
	if __invalid_price_or_discount(doc_name):

		msg_res += _("There are discounts outside 0-100 or negative prices<br>\n")


	# Validar productos duplicados (distinguiendo por item_type)
	res, prod_list = __duplicate_products(doc_name)
	if res:

		msg_res += _("There is duplicate products: {} <br>\n".format(str(prod_list)))

	return msg_res and True or False, msg_res


def is_inconsistent(doc_name):


	sql_str = """
		select count(*) as cuenta from (
			select distinct company, category, reference_1, new_reference_1, year_week, currency, reference_2, new_reference_2,
			CASE WHEN new_reference_1 is null or new_reference_1 = '' THEN reference_1 ELSE new_reference_1 END as res_reference_1,
			CASE WHEN new_reference_2 is null or new_reference_2 = '' THEN reference_2 ELSE new_reference_2 END as res_reference_2
			from tabqp_tmp_sales_orders
			where origin_process = %(origin_process)s
		) as temp_so
		group by company, category, res_reference_1, year_week, currency, res_reference_2
		having cuenta > 1
	"""

	data = frappe.db.sql(sql_str, {"origin_process": doc_name}, as_dict=1)

	return data and True or False


def is_duplicated(doc_name, item_customer):

	sql_str = """
		select count(*) as cuenta from
		(select company, category, reference_1, year_week, currency, reference_2
		from tabqp_tmp_sales_orders
		where origin_process = %(origin_process)s
		group by  company, category, reference_1, year_week, currency, reference_2) as temp
		inner join `tabSales Order` as so on so.company = temp.company and so.qp_category = temp.category
		and so.qp_reference1 = temp.reference_1 and so.qp_year_week = temp.year_week  and so.currency = temp.currency
		and so.qp_reference2 = temp.reference_2
		Where so.customer = %(customer)s
		group by so.company, so.customer, so.qp_category, so.qp_reference1, so.qp_year_week, so.currency, so.qp_reference2
		having cuenta > 1
	"""

	data = frappe.db.sql(sql_str, {"origin_process": doc_name, "customer": item_customer}, as_dict=1)

	res = data and True or False

	if res:

		return res

	else:

		# Al editar reference_1 y reference_2 se debe verificar que no exista dicha orden en el sistema
		sql_str = """
			select count(*) as cuenta from
			(select company, category,
			CASE WHEN new_reference_1 is null or new_reference_1 = '' THEN reference_1 ELSE new_reference_1 END as reference_1,
			year_week, currency,
			CASE WHEN new_reference_2 is null or new_reference_2 = '' THEN reference_2 ELSE new_reference_2 END as reference_2
			from tabqp_tmp_sales_orders
			where origin_process = %(origin_process)s
			group by  company, category, reference_1, year_week, currency, reference_2) as temp
			inner join `tabSales Order` as so on so.company = temp.company and so.qp_category = temp.category
			and so.qp_reference1 = temp.reference_1 and so.qp_year_week = temp.year_week  and so.currency = temp.currency
			and so.qp_reference2 = temp.reference_2
			Where so.customer = %(customer)s
			group by so.company, so.customer, so.qp_category, so.qp_reference1, so.qp_year_week, so.currency, so.qp_reference2
			having cuenta > 1
		"""

		data = frappe.db.sql(sql_str, {"origin_process": doc_name, "customer": item_customer}, as_dict=1)

		return data and True or False


def get_headers(doc_name):

	sql_str = """
		select company, category, reference_1, year_week, currency, reference_2
		from tabqp_tmp_sales_orders
		where origin_process = %(origin_process)s
		group by company, category, reference_1, year_week, currency, reference_2
		order by company, category, reference_1, year_week, currency, reference_2
	"""

	data = frappe.db.sql(sql_str, {"origin_process": doc_name}, as_dict=1)

	return data


def get_details(doc_name, so_header):

	sql_str = """
		select company, customer, store, product, item_type, category, uom, price, empty_price, discount, currency,
		shipping_address, reference_1, reference_2, reference_3, year_week, product_qty
		from tabqp_tmp_sales_orders
		where origin_process = %(origin_process)s and company = %(company)s
		and category = %(category)s and reference_1 = %(reference_1)s and year_week = %(year_week)s
		and currency = %(currency)s and reference_2 = %(reference_2)s
		order by company, category, reference_1, year_week, product, currency, reference_2
	"""

	item_data = frappe.db.sql(sql_str, {
		"origin_process": doc_name, "company": so_header.get('company'), "category": so_header.get('category'),
		"reference_1": so_header.get('reference_1'), "year_week": so_header.get('year_week'),
		"currency": so_header.get('currency'), "reference_2": so_header.get('reference_2')}, as_dict=1)

	return item_data


def search_sales_order(item_customer, so_header):

	so_sql = """
		select name
		from `tabSales Order`
		where company = %(company)s and customer = %(customer)s
		and qp_category = %(category)s
		and currency = %(currency)s
		and qp_reference1 = %(reference_1)s and qp_year_week = %(year_week)s and qp_reference2 = %(reference_2)s
	"""

	rec_so = frappe.db.sql(so_sql, {
		"company": so_header.get('company'), "customer": item_customer,
		"category": so_header.get('category'),
		"reference_1": so_header.get('reference_1'), "year_week": so_header.get('year_week'),
		"currency": so_header.get('currency'), "reference_2": so_header.get('reference_2')}, as_dict=1)

	return rec_so

def set_sales_order_upd(item_customer, data):
	# En sustitución del método search_sales_order al tener que editar reference1 y reference2

	for so_header in data:
		so_header['rec_so'] = ''

		so_sql = """
			select name
			from `tabSales Order`
			where company = %(company)s and customer = %(customer)s
			and qp_category = %(category)s
			and currency = %(currency)s
			and qp_reference1 = %(reference_1)s and qp_year_week = %(year_week)s and qp_reference2 = %(reference_2)s
		"""
		rec_so = frappe.db.sql(so_sql, {
			"company": so_header.get('company'), "customer": item_customer,
			"category": so_header.get('category'),
			"reference_1": so_header.get('reference_1'), "year_week": so_header.get('year_week'),
			"currency": so_header.get('currency'), "reference_2": so_header.get('reference_2')}, as_dict=1)

		if rec_so and len(rec_so) == 1:
			so_header['rec_so'] = rec_so[0].name
		elif len(rec_so) > 1:
			# Por temas de validaciones previas nunca debería pasar por acá
			raise Exception("set_sales_order_upd: Sales Order duplicated in document.")

def prepare_process_history(doc_process):

	detail = {
		"date": now(),
		"origin_process": doc_process
	}

	return detail


def __get_invalid_week_number(doc_name):

	now_iso_week_number = datetime.datetime.now().isocalendar()

	week_number = "{0}-{1}".format(now_iso_week_number[0], str(now_iso_week_number[1]).rjust(2, '0'))

	curr_week_number = str(now_iso_week_number[0]) + '-' + str(now_iso_week_number[1]).rjust(2, '0') + '-' + str(now_iso_week_number[2])

	# Validar que year_week esté vigente (se verifica los dos formatos que se manejan: 'yyyy-ww' y 'yyyy-ww-wd')
	# Vulnerabilidad #6: se agrega formato estricto (antes cualquier texto de 7 o 9 caracteres pasaba)
	sql_str = """
		Select year_week
		from tabqp_tmp_sales_orders
		where origin_process = %(origin_process)s and LENGTH(year_week) = 7 and year_week <= %(now_week_number)s
		UNION ALL
		Select year_week
		from tabqp_tmp_sales_orders
		where origin_process = %(origin_process)s and LENGTH(year_week) = 9 and year_week < %(now_curr_week_number)s
		UNION ALL
		Select year_week
		from tabqp_tmp_sales_orders
		where origin_process = %(origin_process)s and LENGTH(year_week) not in (7, 9)
		UNION ALL
		Select year_week
		from tabqp_tmp_sales_orders
		where origin_process = %(origin_process)s
		and year_week NOT REGEXP '^[0-9]{4}-[0-9]{2}(-[1-7])?$'
	"""
	res = frappe.db.sql(sql_str, {"origin_process": doc_name, "now_week_number": week_number, "now_curr_week_number": curr_week_number}, as_dict=1)

	return res and True or False


def __duplicate_products(doc_name):

	sql_str = """
		select company, category, reference_1, year_week, product, item_type, currency, reference_2, count(product) as count_prod
		from tabqp_tmp_sales_orders
		where origin_process = %(origin_process)s
		group by company, category, reference_1, year_week, product, item_type, currency, reference_2
		having count_prod > 1
	"""

	data = frappe.db.sql(sql_str, {"origin_process": doc_name}, as_dict=1)

	return data and True or False, [x.product for x in data]


def __multiple_companies(doc_name, doc_company):

	# Debe haber una compañía en el grupo a guardar y corresponder con el del archivo

	result = True

	sql_str = """
		select distinct company
		from tabqp_tmp_sales_orders
		where origin_process = %(origin_process)s
	"""
	res = frappe.db.sql(sql_str, {"origin_process": doc_name}, as_dict=1)

	if len(res) == 1 and doc_company == res[0].company:

		result = False

	return result


def __products_belong_to_company(doc_name):

	# Los productos deben pertenecer a la compañía
	# Vulnerabilidad #5: antes solo se comparaba el conteo del PRIMER producto
	# (res_prod[0] vs res[0]); un producto de otra compañía pasaba si no era el primero.
	# Ahora se verifica que NINGÚN producto carezca de Item Default para la compañía.

	sql_str = """
		select tmp_so.product
		from tabqp_tmp_sales_orders tmp_so
		where tmp_so.origin_process = %(origin_process)s
		and not exists (
			select 1 from `tabItem Default` item_def
			where item_def.parent = tmp_so.product and item_def.company = tmp_so.company
			and item_def.parentfield = 'item_defaults'
			and item_def.parenttype = 'Item'
		)
		limit 1
	"""
	res = frappe.db.sql(sql_str, {"origin_process": doc_name}, as_dict=1)

	return res and True or False

def __store_belong_to_company(doc_name, doc_company):

	# Las bodegas deben pertenecer a la compañía

	sql_str = """

		select drb_tmp.store from
		(select distinct store
		from tabqp_tmp_sales_orders tmp_so
		where origin_process = %(origin_process)s) as drb_tmp
		where drb_tmp.store not in (
			select SUBSTRING_INDEX(name, ' - ', 1) as store
			from `tabWarehouse`
			where company = %(company_id)s)
	"""
	res = frappe.db.sql(sql_str, {"origin_process": doc_name, "company_id": doc_company}, as_dict=1)

	return res and True or False


def __group_by_currency(doc_name):

	# Validar que sea un mismo tipo de moneda por sales order a crear
	sql_str = """
		Select count(currency) as curr from (
			select company, category, reference_1, year_week, reference_2, currency
			from tabqp_tmp_sales_orders
			where origin_process = %(origin_process)s
			group by  company, category, reference_1, year_week, reference_2, currency
		) as dbtbl
		group by company, category, reference_1, year_week, reference_2 
		having curr > 1
	"""
	res = frappe.db.sql(sql_str, {"origin_process": doc_name}, as_dict=1)

	return res and True or False


def __group_by_shipping_address(doc_name):

	# Validar que sea un mismo tipo de dirección de envío por sales order a crear
	sql_str = """
		Select count(shipping_address) as ship_addr from (
			select company, category, reference_1, year_week, shipping_address, currency, reference_2
			from tabqp_tmp_sales_orders
			where origin_process = %(origin_process)s
			group by  company, category, reference_1, year_week, shipping_address, currency, reference_2
		) as dbtbl
		group by company, category, reference_1, year_week, currency, reference_2
		having ship_addr > 1
	"""
	res = frappe.db.sql(sql_str, {"origin_process": doc_name}, as_dict=1)

	result = res and True or False

	# Validar que exista la dirección de envío en la BD
	if not result:

		sql_str = """
			select tso.shipping_address, addr.name
			from tabqp_tmp_sales_orders as tso
			left outer join tabAddress as addr on tso.shipping_address = addr.name
			where tso.origin_process = %(origin_process)s and addr.name is Null and tso.shipping_address is not Null
			group by  tso.company, tso.category, tso.reference_1, tso.year_week, tso.shipping_address, tso.currency, tso.reference_2
		"""
		res = frappe.db.sql(sql_str, {"origin_process": doc_name}, as_dict=1)

		result = res and True or False

	return result

def __shipping_address_not_of_customer(doc_name, item_customer):

	# Vulnerabilidad #4: antes solo se validaba que la dirección EXISTIERA en tabAddress.
	# Ahora debe estar vinculada (Dynamic Link) al cliente de la orden, para evitar
	# usar direcciones de otros clientes (fuga de datos / desvío de entregas).
	sql_str = """
		select distinct tso.shipping_address
		from tabqp_tmp_sales_orders as tso
		where tso.origin_process = %(origin_process)s
		and tso.shipping_address is not null and tso.shipping_address != ''
		and not exists (
			select 1 from `tabDynamic Link` dl
			where dl.parenttype = 'Address' and dl.parent = tso.shipping_address
			and dl.link_doctype = 'Customer' and dl.link_name = %(customer)s
		)
	"""
	res = frappe.db.sql(sql_str, {"origin_process": doc_name, "customer": item_customer}, as_dict=1)

	return res and True or False


def __invalid_price_or_discount(doc_name):

	# Vulnerabilidad #7: descuento fuera de 0..100 o precio negativo generan órdenes con montos manipulados
	sql_str = """
		select name
		from tabqp_tmp_sales_orders
		where origin_process = %(origin_process)s
		and ((discount is not null and (discount < 0 or discount > 100))
			or (empty_price = '0' and (price is null or price < 0)))
		limit 1
	"""
	res = frappe.db.sql(sql_str, {"origin_process": doc_name}, as_dict=1)

	return res and True or False


def __group_by_new_references(doc_name):

	# Validar que sea un mismo registro de new_reference_1 y/o new_reference_2 por sales order a crear
	sql_str = """
		Select count(*) as cuenta from (
			select company, category,
			reference_1, new_reference_1,
			year_week, currency,
			reference_2, new_reference_2
			from tabqp_tmp_sales_orders
			where origin_process = %(origin_process)s
			group by  company, category, reference_1, new_reference_1, year_week, currency, reference_2, new_reference_2
		) as dbtbl
		group by company, category, reference_1, year_week, currency, reference_2
		having cuenta > 1
	"""

	res = frappe.db.sql(sql_str, {"origin_process": doc_name}, as_dict=1)

	return res and True or False

def __check_new_order_with_update(doc_name, item_customer, so_header):

	so_sql = """
		select name
		from `tabSales Order`
		where company = %(company)s and customer = %(customer)s
		and qp_category = %(category)s
		and currency = %(currency)s
		and qp_reference1 = %(reference_1)s and qp_year_week = %(year_week)s and qp_reference2 = %(reference_2)s
	"""

	rec_so = frappe.db.sql(so_sql, {
		"company": so_header.get('company'), "customer": item_customer,
		"category": so_header.get('category'),
		"reference_1": so_header.get('reference_1'), "year_week": so_header.get('year_week'),
		"currency": so_header.get('currency'), "reference_2": so_header.get('reference_2')}, as_dict=1)

	if rec_so:

		return False

	else:

		sql_str = """
			select company, category, reference_1, year_week, currency, reference_2
			from tabqp_tmp_sales_orders
			where origin_process = %(origin_process)s
			and company = %(company)s
			and category = %(category)s
			and currency = %(currency)s
			and reference_1 = %(reference_1)s and year_week = %(year_week)s and reference_2 = %(reference_2)s
			and (new_reference_1 is not null and new_reference_1 != ''
			or new_reference_2 is not null and new_reference_2 != '')
			group by company, category, reference_1, year_week, currency, reference_2
			order by company, category, reference_1, year_week, currency, reference_2
		"""

		data = frappe.db.sql(sql_str, {
			"origin_process": doc_name, "company": so_header.get('company'),
			"category": so_header.get('category'),
			"reference_1": so_header.get('reference_1'), "year_week": so_header.get('year_week'),
			"currency": so_header.get('currency'), "reference_2": so_header.get('reference_2')}, as_dict=1)

		return data and True or False


def __get_new_reference(doc_name, so_header):

	# Obtener el valor de la referencia 1 y 2
	sql_str = """
		select reference_1, new_reference_1, reference_2, new_reference_2
		from tabqp_tmp_sales_orders
		where origin_process = %(origin_process)s and company = %(company)s
		and category = %(category)s and reference_1 = %(reference_1)s and year_week = %(year_week)s
		and currency = %(currency)s and reference_2 = %(reference_2)s
		group by company, category, reference_1, year_week, currency, reference_2
		order by company, category, reference_1, year_week, currency, reference_2
	"""

	data = frappe.db.sql(sql_str, {
		"origin_process": doc_name, "company": so_header.get('company'), "category": so_header.get('category'),
		"reference_1": so_header.get('reference_1'), "year_week": so_header.get('year_week'),
		"currency": so_header.get('currency'), "reference_2": so_header.get('reference_2')}, as_dict=1)

	ref_1 = data[0].get('new_reference_1') or data[0].get('reference_1')
	ref_2 = data[0].get('new_reference_2') or ''

	return ref_1, ref_2


def __get_uom_from_list(item_name, item_uom):

	return frappe.db.get_list('UOM Conversion Detail',
		filters={
			'parenttype': 'Item',
			'parentfield': 'uoms',
			'parent': item_name,
			'uom': item_uom
		},
		fields=['uom', 'conversion_factor'],
		order_by='conversion_factor desc',
	)


def __transform_year_week(year_week):

	date_content = year_week.split('-')

	if len(date_content) == 3:

		dates_dict = __get_week_dates()

		res = dates_dict[year_week] # Se asume que debe existir en la lista la llave a consultar

	else:

		param_year = int(date_content[0])
		param_week = int(date_content[1])

		# primer lunes de la semana
		d = datetime.date(param_year, 1, 1)
		delta_days = d.isoweekday() - 1
		delta_weeks = param_week
		if param_year == d.isocalendar()[0]:
			delta_weeks -= 1
		delta = datetime.timedelta(days=-delta_days, weeks=delta_weeks)
		res = d + delta

	return res


def __get_week_dates():

	res = {}

	current_week = datetime.datetime.now().isocalendar()

	for x in range(current_week[2], 8):

		date_format = "{} {} {}".format(current_week[0], current_week[1], x)

		res_format = datetime.datetime.strptime(date_format, '%G %V %u')

		p_day = res_format.day
		p_month = res_format.month
		p_year = res_format.year

		p_key =  "{0}-{1}-{2}".format(current_week[0], str(current_week[1]).rjust(2, '0'), x)

		res[p_key] = datetime.datetime(p_year, p_month, p_day, 0, 0, 00, 00000).strftime("%Y-%m-%d")

	return res


def __get_item_customer(origin_process, param_customer, param_company):

	res = ""

	sql_str = """
		select distinct customer
		from tabqp_tmp_sales_orders
		where origin_process = %(origin_process)s
	"""
	data = frappe.db.sql(sql_str, {"origin_process": origin_process}, as_dict=1)

	if (len(data) == 1 and data[0].customer and data[0].customer == param_customer) or (len(data) == 1 and not data[0].customer):

		res = param_customer

	else:

		raise Exception("File client mismatch: {} Result: {}".format(param_customer, data))

	# Validar que el cliente a registrar pertenece a la compañía

	sql_str = """
		select parent as customer_id
		from `tabParty Account`
		where parent = %(customer_id)s and company = %(company_id)s and parentfield = 'accounts' and parenttype = 'Customer'
	"""
	res_customer = frappe.db.sql(sql_str, {"customer_id": res, "company_id": param_company}, as_dict=1)

	if not res_customer:

		raise Exception("The client does not belong to the company")

	return res


def is_other_currency(doc_name, item_customer):

	so_sql = """
		SELECT drb_so.name FROM
			(select company, category, reference_1, year_week, currency, reference_2
			from tabqp_tmp_sales_orders
			where origin_process = %(origin_process)s
			group by  company, category, reference_1, year_week, currency, reference_2) as drb_temp
		INNER JOIN
			(select name, company, qp_category, qp_reference1, qp_year_week, currency, qp_reference2
			from `tabSales Order`
			where customer = %(customer)s) as drb_so
			ON drb_temp.company = drb_so.company and drb_temp.category = drb_so.qp_category
			and drb_temp.reference_1 = drb_so.qp_reference1
			and drb_temp.year_week = drb_so.qp_year_week
			and drb_temp.reference_2 = drb_so.qp_reference2
		WHERE drb_temp.currency != drb_so.currency
	"""

	rec_so = frappe.db.sql_list(so_sql, {"origin_process": doc_name, "customer": item_customer})

	return rec_so and True or False, str(rec_so)


def get_list_price(company, product_id):

	so_sql = """
		SELECT drb_def.default_price_list FROM `tabItem Default` as drb_def
		INNER JOIN tabItem as drb_item on drb_def.parent =  drb_item.name
		WHERE drb_def.parentfield = 'item_defaults' AND drb_def.parenttype = 'Item'
		AND drb_def.company = %(company_name)s AND drb_def.parent = %(product)s
		LIMIT 1;
	"""

	rec_price_list = frappe.db.sql_list(so_sql, {"company_name": company, "product": product_id})

	return rec_price_list and rec_price_list[0] or ''
