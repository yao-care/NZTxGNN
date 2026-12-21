---
layout: default
title: Etoposide Phosphate
parent: Model Prediction Only (L5)
nav_order: 216
evidence_level: L5
indication_count: 10
drugbank_id: DB00773
monitor_inn: "Etoposide"
predicted_indications: ["well-differentiated fetal adenocarcinoma of the lung", "primary pulmonary lymphoma", "pulmonary blastoma", "Ewing sarcoma", "botryoid-type embryonal rhabdomyosarcoma of the vagina", "rhabdomyosarcoma (disease)", "embryonal extrahepatic bile duct rhabdomyosarcoma", "parameningeal embryonal rhabdomyosarcoma", "extrahepatic bile duct rhabdomyosarcoma", "prostate embryonal rhabdomyosarcoma"]
last_modified_at: 2026-12-22
description: "Etoposide Phosphate: predicted new indication Well-differentiated fetal adenocarcinoma of the lung (evidence level L5). In New Zealand: 6 Pharmac Schedule items"
---

# Etoposide Phosphate
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **10** 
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

## Etoposide Phosphate: Well-differentiated fetal adenocarcinoma of the lung
{: .text-alpha }

## One-Sentence Summary

Etoposide phosphate is a water-soluble prodrug of etoposide, a cytotoxic topoisomerase II inhibitor used in cancer chemotherapy.
The TxGNN model predicts it may be effective for **well-differentiated fetal adenocarcinoma of the lung**.
The data compiled for this report contain **no clinical trials** and **1 publication** (a case report and literature review of a related rare lung tumour), so direct supporting evidence is very limited.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Well-differentiated fetal adenocarcinoma of the lung |
| TxGNN Prediction Score | 0.9994 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (6 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 6 |
| Number of Authorizations | 6 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for etoposide phosphate: "Etoposide causes the induction of DNA strand breaks by an interaction with DNA-topoisomerase II or the formation of free radicals, leading to cell cycle arrest, primarily at the G2 stage of the cell cycle, and cell death." ([DailyMed: Avopef (etoposide) prescribing information, AVYXA Pharma, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=acc1e443-ef7b-486f-a638-710a20e81059), label version 2026-10-07; accessed 2026-12-21.) Etoposide phosphate is converted in the body to etoposide. Etoposide is a topoisomerase II inhibitor that causes DNA strand breaks and kills rapidly dividing cells. This mechanism is not specific to one tumour type, so it could in principle apply to other malignancies.

Well-differentiated fetal adenocarcinoma is one of the three tumour types grouped under pulmonary blastoma, a very rare malignant lung tumour. The only publication found describes a patient with classic biphasic pulmonary blastoma. The authors state that no standard treatment guidelines exist because the tumour is so rare. They treated their patient with nedaplatin plus paclitaxel, not with this drug.

The model's prediction therefore rests on computational association rather than any study of this drug in this disease. It is a hypothesis, not an established use.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [33107372](https://pubmed.ncbi.nlm.nih.gov/33107372/) | 2020 | Case report and literature review | The Journal of International Medical Research | Describes a patient with classic biphasic pulmonary blastoma treated with surgery and then adjuvant nedaplatin plus paclitaxel. No standard treatment guidelines exist because of the tumour's rarity. The available abstract does not mention etoposide phosphate or etoposide. |

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 332704 | Vepesid | Etoposide | Cap 100 mg | Yes |
| 332690 | Vepesid | Etoposide | Cap 50 mg | Yes |
| 2204118 | Baxter | Etoposide | Inj 1 mg for ECP | Yes |
| 2480913 | Rex Medical | Etoposide | Inj 20 mg per ml, 5 ml vial | Yes |
| 2207613 | Baxter | Etoposide phosphate | Inj 1 mg (of etoposide base) for ECP | Yes |
| 493953 | Etopophos | Etoposide phosphate | Inj 100 mg (of etoposide base) | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

They are single-ingredient products in oral capsule (50 mg and 100 mg) and injectable forms, including the brands Vepesid and Etopophos.

---

## Cytotoxicity

The details below reflect general knowledge of the drug class, not the local data. Please refer to the package insert warnings and precautions for product-specific information.

| Item | Content |
|------|------|
| Cytotoxicity Classification | Conventional cytotoxic (topoisomerase II inhibitor, podophyllotoxin derivative) |
| Myelosuppression Risk | High (dose-limiting; leukopenia, neutropenia and thrombocytopenia are expected) |
| Emetogenicity Classification | Low to moderate |
| Monitoring Items | Complete blood count with differential, liver and renal function |
| Handling Protection | Must follow cytotoxic drug handling regulations |

---

## Safety Considerations

Please refer to the package insert for safety information. No drug-interaction records were found in the data compiled for this report.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
No clinical trial and no publication directly studies this drug for well-differentiated fetal adenocarcinoma of the lung. The only publication is a case report on a related rare tumour in which a different regimen was used. The prediction score is high, but the evidence level is L5 (model prediction only).

**To proceed, the following is needed:**
- Published or registered studies of etoposide-containing regimens specifically in well-differentiated fetal adenocarcinoma or pulmonary blastoma
- Detailed mechanism of action data
- Package insert warnings and contraindications, which the data compiled for this report did not include
- Confirmation of the locally approved indications and available formulations in New Zealand

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Currently, detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Avopef (etoposide) prescribing information, AVYXA Pharma, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=acc1e443-ef7b-486f-a638-710a20e81059) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

