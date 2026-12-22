---
layout: default
title: Phenoxybenzamine
parent: Model Prediction Only (L5)
nav_order: 361
drugbank_id: DB00925
evidence_level: L5
indication_count: 2
last_modified_at: 2026-11-24
description: "Phenoxybenzamine: predicted new indication Primary hereditary glaucoma (evidence level L5). Approved use: Adrenal gland pheochromocytoma / phaeochromocytoma"
monitor_inn: "Phenoxybenzamine"
predicted_indications: ["primary hereditary glaucoma", "open-angle glaucoma"]
---

# Phenoxybenzamine
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **2** 
{: .fs-6 .fw-300 }

---

## Table of Contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

<div id="pharmacist" markdown="1">

## Pharmacist Assessment Report

</div>

## Phenoxybenzamine: From Pheochromocytoma to Primary Hereditary Glaucoma
{: .text-alpha }

## One-Sentence Summary

Phenoxybenzamine is an irreversible, non-selective alpha-adrenergic blocker, originally used to control hypertension and sweating in pheochromocytoma.
The TxGNN model predicts it may be effective for **primary hereditary glaucoma** (and also open-angle glaucoma as a second prediction),
but there are currently **0 clinical trials** and **0 publications** supporting this direction, so the evidence is model prediction only.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Adrenal gland pheochromocytoma / phaeochromocytoma (the New Zealand licence has no approved indication text on record) |
| Predicted New Indication | Primary hereditary glaucoma |
| TxGNN Prediction Score | 0.9955 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Clinical Pharmacology section of the US FDA-approved prescribing information for phenoxybenzamine: "Phenoxybenzamine hydrochloride is a long-acting, adrenergic, alpha -receptor-blocking agent, which can produce and maintain “chemical sympathectomy” by oral administration. It increases blood flow to the skin, mucosa and abdominal viscera, and lowers both supine and erect blood pressures." ([DailyMed: phenoxybenzamine hydrochloride prescribing information, Amneal Pharmaceuticals NY LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0be6a394-cd10-42fc-97cf-ad53d81d8d93), label version 2026-07-03; accessed 2026-11-19.) Based on known pharmacology, phenoxybenzamine is an irreversible, non-selective alpha-adrenergic antagonist. It blocks alpha-1 and alpha-2 adrenoceptors, including the α1D and α2B subtypes. Its efficacy in pheochromocytoma, where it controls catecholamine-driven hypertension and sweating, is established.

The link to glaucoma is only theoretical. Alpha-blockade could alter ocular vascular tone, aqueous humour production or uveoscleral outflow, and adrenergic pathways are an established target class in glaucoma therapy (for example, alpha-2 agonists). However, primary hereditary (congenital/juvenile) glaucoma is mainly caused by developmental anomalies of the trabecular meshwork and anterior chamber angle (for example, CYP1B1 and MYOC variants). Pharmacological alpha-blockade is not expected to correct this structural pathology.

The second prediction, open-angle glaucoma (score 0.9948), faces similar problems. Phenoxybenzamine's effect on intraocular pressure is not established, and systemic hypotension could worsen optic nerve head perfusion. Well-established, safer topical alternatives already exist. The very high TxGNN scores are therefore computational signals only and should not be read as evidence of efficacy.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2457636 | BNM | Phenoxybenzamine hydrochloride | Cap 10 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Cytotoxicity

Phenoxybenzamine is not a cytotoxic anticancer agent. It is an alpha-blocker used for symptom control in pheochromocytoma, so no cytotoxicity assessment applies.

## Safety Considerations

- **Contraindications (associations in the data, not label text)**: kidney disease, pyoureter, hypotensive disorder, coronary artery disease.
- **Receptor interactions**: Phenoxybenzamine antagonises the α1D-adrenoceptor (ADRA1D) and α2B-adrenoceptor (ADRA2B). It is not a selective antagonist and acts at other alpha-adrenoceptors too. No drug-drug interaction severity levels were available.
- **Expected systemic effects (from the mechanistic assessment)**: orthostatic hypotension, reflex tachycardia and nasal congestion. Hypotension is of particular concern in glaucoma because of the risk of reduced optic nerve perfusion.

Please refer to the package insert for full warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The predictions rest on model scores alone, with no clinical trials or literature. The mechanism does not address the structural cause of hereditary glaucoma, and systemic adverse effects are a concern.

<!-- review:begin nz-lic-20261031-phenoxybenzamine-1 -->

> **Review correction (2026-10-31)**: Originally stated: "The mechanism does not address the structural cause of hereditary glaucoma, and systemic adverse effects are a concern. The only New Zealand licence is cancelled, and safer topical alternatives exist." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-phenoxybenzamine-1 -->

**To proceed, the following is needed:**
- A targeted literature search on alpha-blockers and intraocular pressure, beyond the data compiled here
- Preclinical ocular pharmacology data (IOP effect, ocular perfusion, local tolerability)
- Mechanism of action data from DrugBank
- Package insert warnings and contraindications from Medsafe
- A review of the regulatory pathway

<!-- review:begin nz-lic-20261106-phenoxybenzamine-2 -->

> **Review correction (2026-11-06)**: Originally stated: "An assessment of whether a topical ocular formulation is feasible, given that only a 10 mg capsule has been licensed in New Zealand / A review of the regulatory pathway, given the cancelled market status" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-phenoxybenzamine-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "The only New Zealand licence is cancelled, and safer topical alternatives exist" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "An assessment of whether a topical ocular formulation is feasible, given that only a 10 mg capsule has been licensed in New Zealand , given " | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: phenoxybenzamine hydrochloride prescribing information, Amneal Pharmaceuticals NY LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0be6a394-cd10-42fc-97cf-ad53d81d8d93) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

