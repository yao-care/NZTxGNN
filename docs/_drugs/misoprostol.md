---
layout: default
title: Misoprostol
parent: Model Prediction Only (L5)
nav_order: 305
evidence_level: L5
indication_count: 2
last_modified_at: 2026-11-24
description: "Misoprostol: predicted new indication Amenorrhea (evidence level L5). Approved use: Not stated in the licence data"
monitor_inn: "MISOPROSTOL"
predicted_indications: ["amenorrhea (disease)", "atypical coarctation of aorta"]
---

# Misoprostol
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

## Misoprostol: From an Unspecified Original Indication to Amenorrhea
{: .text-alpha }

## One-Sentence Summary

Misoprostol is a prostaglandin E1 analogue. The New Zealand licence data compiled for this report do not state its approved indication.
The TxGNN model predicts it may be effective for **amenorrhea**, but there are **no registered clinical trials** and only **7 publications**, none of which show that misoprostol treats amenorrhea. The prediction rests on model output rather than clinical evidence.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not stated in the licence data |
| Predicted New Indication | Amenorrhea |
| TxGNN Prediction Score | 0.9964 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for diclofenac sodium and misoprostol (a combination product containing misoprostol): "Misoprostol Misoprostol is a synthetic PGE1 analog with gastric antisecretory and mucosal protective properties. Misoprostol can increase bicarbonate and mucus production, but it has been shown at doses 200 mcg and above that are also antisecretory." ([DailyMed: diclofenac sodium and misoprostol prescribing information, Mylan Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a7701e8c-4e16-4165-8b83-de2c08d5ded3), label version 2026-08-31; accessed 2026-11-19.) Misoprostol is a prostaglandin E1 analogue that induces uterine contraction and cervical ripening, and it is used in obstetric and gynaecological settings such as medical abortion and management of missed abortion.

The retrieved literature is about pregnancy termination and pregnancy-related conditions. Amenorrhea appears in these papers mainly as an eligibility criterion (for example, "amenorrhea ≤35 days" in early pregnancy studies), not as a condition being treated. One regimen, low-dose mifepristone plus misoprostol before expected menstruation, was studied to prevent unintended pregnancy, which is only loosely related to menstrual regulation.

Amenorrhea is a symptom with many possible causes (pregnancy, hypothalamic, pituitary, ovarian or uterine), and there is no established mechanism by which a prostaglandin agonist would restore menstrual cycles. The high TxGNN score most likely reflects network proximity to reproductive and pregnancy-related terms rather than a true therapeutic link. The mechanistic rationale is therefore weak.

A second prediction, atypical coarctation of the aorta (score 0.9930), has no trials or literature. It is a structural congenital anomaly treated by surgical or endovascular repair, and misoprostol's vasodilatory activity is not expected to correct it. It is not considered further.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [27678099](https://pubmed.ncbi.nlm.nih.gov/27678099/) | 2017 | RCT | Reproductive Sciences | 744 women with ultra-early pregnancy (amenorrhea ≤35 days) compared hospital-administered and self-administered misoprostol after low-dose mifepristone for medical abortion |
| [25394644](https://pubmed.ncbi.nlm.nih.gov/25394644/) | 2015 | RCT (dose-ranging) | Reproductive Sciences | 2,500 women with ultra-early pregnancy received mifepristone at 5 decreasing doses followed by oral misoprostol 200 µg; the primary endpoint was complete abortion without surgery |
| [26405260](https://pubmed.ncbi.nlm.nih.gov/26405260/) | 2015 | Interventional study | Human Reproduction | Low-dose mifepristone plus misoprostol before expected menstruation, studied for preventing unintended pregnancy |
| [29974571](https://pubmed.ncbi.nlm.nih.gov/29974571/) | 2018 | Interventional study | J Obstet Gynaecol Res | Safety and efficacy of low-dose mifepristone with self-administered misoprostol for early pregnancy termination |
| [1486304](https://pubmed.ncbi.nlm.nih.gov/1486304/) | 1992 | Review | BMJ | Medical management of missed abortion and anembryonic pregnancy |
| [26001691](https://pubmed.ncbi.nlm.nih.gov/26001691/) | 2015 | Review | J Obstet Gynaecol Can | Endometrial ablation for abnormal uterine bleeding; not specific to misoprostol |
| [37113350](https://pubmed.ncbi.nlm.nih.gov/37113350/) | 2023 | Case report | Cureus | Acute fatty liver of pregnancy in a patient presenting with amenorrhea; not a misoprostol treatment study |

None of these studies tests misoprostol as a treatment for amenorrhea.

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 561630 | Cytotec | Misoprostol | Tab 200 mcg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-pk-20261224-misoprostol-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for misoprostol. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "Misoprostol is extensively absorbed, and undergoes rapid de esterification to its free acid, which is responsible for its clinical activity and, unlike the parent compound, is detectable in plasma. The alpha side chain undergoes beta oxidation and the beta side chain undergoes omega oxidation followed by reduction of the ketone to give prostaglandin F analogs. In normal volunteers, misoprostol is rapidly absorbed after oral administration with a T max of misoprostol acid of 12 ± 3 minutes and a terminal half-life of 20 minutes to 40 minutes." |

Source: [DailyMed: misoprostol prescribing information, GenBioPro, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=21e20753-4a67-ce4e-e063-6394a90aa598), label version 2026-06-06; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-misoprostol-1 -->

<!-- review:begin nz-lsmpc-20261225-misoprostol-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Cytotec, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> CYTOTEC is indicated for coadministration with non-steroidal anti-inflammatory drugs (NSAIDs) for the prevention of ulcers and erosions induced by NSAIDs in adults.
> CYTOTEC is indicated for the treatment of duodenal and gastric ulcers in adults. CYTOTEC is also effective in healing a significant number of duodenal ulcers refractory to H2-blocker therapy.

Source: [Cytotec — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/c/Cytotectab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 561630; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-misoprostol-1 -->

## Safety Considerations

- **Disease associations from the knowledge graph (not label text)**: PrimeKG records drug-disease contraindication links for misoprostol with the following conditions:
  - Cardiovascular: hypertension, congestive heart failure, myocardial infarction, coronary thrombosis, stroke and cerebrovascular disorders, cerebral infarction, and other heart disease
  - Hepatic and gastrointestinal: liver failure, liver disease, drug-induced liver injury, inflammatory bowel disease, and active peptic ulcer disease
  - Respiratory and haematological: asthma (including intrinsic and allergic forms), blood coagulation disease, hemoglobinopathy, and anaemia (including macrocytic)
  - Other: gallbladder disease, substance abuse/dependence, and non-infectious meningitis
- **Drug Interactions** (100 interactions were found; the main ones are listed):
  - **Major**: dinoprostone (topical)
  - **Moderate**: magnesium-containing antacids (magnesium oxide, magnesium carbonate, magnesium hydroxide, magaldrate) and quinapril
  - **Minor**: sodium citrate, aluminium hydroxide, calcium carbonate, sodium bicarbonate and naproxen
- **Pregnancy**: the data compiled for this report note a teratogenic risk, including vascular disruption defects.

Please refer to the package insert for label warnings and contraindications, because these were not available.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has no registered trials, and the published studies concern pregnancy termination rather than treatment of amenorrhea. No plausible mechanism links a prostaglandin E1 analogue to restoring menstrual cycles.

<!-- review:begin nz-lic-20261031-misoprostol-1 -->

> **Review correction (2026-10-31)**: Originally stated: "No plausible mechanism links a prostaglandin E1 analogue to restoring menstrual cycles. The only New Zealand licence is cancelled, and the label safety data could not be retrieved." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-misoprostol-1 -->

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications (a blocking gap for safety screening)
- Mechanism of action data from DrugBank
- Evidence that misoprostol can treat a specific cause of amenorrhea, such as preclinical or clinical studies
- Clarification of the original approved indication
- A review of the pregnancy-related teratogenic risk against any proposed use in women of reproductive age

<!-- review:begin nz-lic-20261106-misoprostol-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of the original approved indication and the regulatory status of the cancelled licence" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-misoprostol-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "The only New Zealand licence is cancelled, and the label safety data could not be retrieved" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "and the regulatory status of the cancelled licence" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: diclofenac sodium and misoprostol prescribing information, Mylan Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a7701e8c-4e16-4165-8b83-de2c08d5ded3) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: misoprostol prescribing information, GenBioPro, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=21e20753-4a67-ce4e-e063-6394a90aa598) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Cytotec added as a quotation | Added a sourced section | [Cytotec — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/c/Cytotectab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

