---
layout: default
title: Ethambutol Hydrochloride
parent: Model Prediction Only (L5)
nav_order: 212
evidence_level: L5
indication_count: 5
drugbank_id: DB00330
monitor_inn: "Ethambutol"
predicted_indications: ["epiglottitis", "laryngitis", "meningococcal infection", "peritonitis", "infectious otitis media"]
last_modified_at: 2026-12-23
description: "Ethambutol Hydrochloride: predicted new indication Epiglottitis (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Ethambutol Hydrochloride
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **5** 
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

## Ethambutol Hydrochloride: Epiglottitis
{: .text-alpha }

## One-Sentence Summary

Ethambutol hydrochloride is an antituberculosis medicine marketed in New Zealand.
The TxGNN model predicts it may be useful for **epiglottitis**, but the data compiled for this report contain **no registered clinical trials** and only **1 publication** that touches on this direction (a case series of laryngeal tuberculosis in which the epiglottis was one of the affected sites).

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Epiglottitis |
| TxGNN Prediction Score | 0.9990 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Number of Authorizations | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of ethambutol hydrochloride as: Arabinosyltransferase A inhibitor ([ChEMBL CHEMBL3140361 (ethambutol hydrochloride): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL3140361), CC BY-SA 3.0; accessed 2026-12-22.) Ethambutol is known as a drug used in combination regimens against mycobacterial infection, and the literature compiled for this report shows it being used together with isoniazid and rifampicin in tuberculosis that involves the larynx.

The only link to the predicted disease is indirect. The single publication is a series of 41 cases of laryngeal tuberculosis, in which the epiglottis was among the laryngeal sites affected. That is tuberculosis involving the epiglottis, not epiglottitis in the general sense, which is most often an acute bacterial infection of the epiglottis. The data compiled for this report contain no study that tests ethambutol in epiglottitis itself. The model score therefore reflects a computational association and should not be read as evidence of benefit.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [2806495](https://pubmed.ncbi.nlm.nih.gov/2806495/) | 1989 | Case series | The European respiratory journal | 41 cases of laryngeal tuberculosis (1975–1985). The epiglottis was one of the affected sites, after the true vocal cords. Patients were usually treated with isoniazid, rifampicin and ethambutol. |

This study concerns laryngeal tuberculosis, not epiglottitis as a disease in its own right, so it does not directly study the predicted indication.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2540746 | EMB Fatol | Ethambutol hydrochloride | Tab 100 mg | Yes |
| 2244969 | Myambutol | Ethambutol hydrochloride | Tab 400 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

Please refer to the package insert for safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction score is high, but no clinical trial and no study of epiglottitis itself supports it. The only related publication concerns tuberculosis of the larynx. The evidence level is therefore L5 (model prediction only).

**To proceed, the following is needed:**
- Mechanism of action data to judge whether ethambutol could plausibly act on the organisms that cause epiglottitis
- Studies or case data on ethambutol in epiglottitis specifically
- Safety information from the package insert, including warnings, contraindications and interactions
- Confirmation of the approved indication text for the New Zealand licences

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-22 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [ChEMBL CHEMBL3140361 (ethambutol hydrochloride): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL3140361) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

