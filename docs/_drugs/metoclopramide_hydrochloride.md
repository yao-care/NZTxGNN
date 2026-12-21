---
layout: default
title: Metoclopramide Hydrochloride
parent: Model Prediction Only (L5)
nav_order: 343
evidence_level: L5
indication_count: 2
drugbank_id: DB01233
monitor_inn: "Metoclopramide"
predicted_indications: ["gastroduodenitis", "peptic ulcer perforation"]
last_modified_at: 2026-12-22
description: "Metoclopramide Hydrochloride: predicted new indication Gastroduodenitis (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Metoclopramide Hydrochloride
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

## Metoclopramide Hydrochloride: Gastroduodenitis
{: .text-alpha }

## One-Sentence Summary

The TxGNN model predicts it may be useful for **gastroduodenitis**, but **no clinical trials** and **no publications that directly study this disease** are currently available.
The supporting literature (20 publications) covers gastroduodenal motility, which is related but not the same as the predicted disease.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Gastroduodenitis |
| TxGNN Prediction Score | 0.9990 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Number of Authorizations | 2 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for metoclopramide hydrochloride: "Metoclopramide stimulates motility of the upper gastrointestinal tract without stimulating gastric, biliary, or pancreatic secretions. The exact mechanism of action of metoclopramide in the treatment of gastroesophageal reflux and acute and recurrent diabetic gastroparesis has not been fully established." ([DailyMed: Reglan (metoclopramide hydrochloride) prescribing information, ANI Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=de55c133-eb08-4a35-91a2-5dc093027397), label version 2026-02-09; accessed 2026-12-21.) The following is taken from the retrieved literature rather than from a mechanism record. Metoclopramide is described there as a dopamine antagonist and gastroprokinetic agent that increases lower oesophageal sphincter pressure and stimulates gastroduodenal motility (PMID 6382574).

Human studies show that metoclopramide increases the size of antral contractions and links duodenal contractions more closely to those of the antrum (PMID 4996971). Studies of gastroduodenal reflux also note that some drugs act by enhancing gastric emptying (PMID 7017896). A drug that improves antroduodenal coordination could plausibly help conditions of the stomach and duodenum, which is the rationale for the prediction.

This link is indirect. The retrieved publications examine motility and symptoms such as gastric stasis and vomiting. None tests metoclopramide in inflammation of the stomach and duodenum (gastroduodenitis) itself, so the prediction remains a model-based hypothesis.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

None of the publications below studies gastroduodenitis directly. They are listed because they address metoclopramide's effects on gastroduodenal function. Study types are inferred from titles and abstracts.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [38059896](https://pubmed.ncbi.nlm.nih.gov/38059896/) | 2024 | RCT (double-blind) | Am J Gastroenterol | Evaluated intravenous metoclopramide for gastric visualization at endoscopy in patients with active upper gastrointestinal bleeding |
| [6382574](https://pubmed.ncbi.nlm.nih.gov/6382574/) | 1984 | Review | Scand J Gastroenterol Suppl | Dopamine antagonists such as metoclopramide raise lower oesophageal sphincter pressure and stimulate gastroduodenal motility |
| [7017896](https://pubmed.ncbi.nlm.nih.gov/7017896/) | 1981 | Review | Scand J Gastroenterol Suppl | Treatment of duodeno-gastric reflux is limited; some drugs act by enhancing gastric emptying |
| [4996971](https://pubmed.ncbi.nlm.nih.gov/4996971/) | 1971 | Human study (23 subjects) | Gut | Metoclopramide increased antral contraction size and linked duodenal contractions more closely to the antrum |
| [7886398](https://pubmed.ncbi.nlm.nih.gov/7886398/) | 1994 | Human study | Scand J Gastroenterol | Compared cisapride and metoclopramide effects on digestive and interdigestive antroduodenal motility |
| [7072665](https://pubmed.ncbi.nlm.nih.gov/7072665/) | 1982 | Case series (children) | Am J Dis Child | In nine children with gastric stasis or unexplained vomiting, metoclopramide increased gastric and duodenal wave activity, with clinical improvement |
| [8354146](https://pubmed.ncbi.nlm.nih.gov/8354146/) | 1993 | Human study (33 patients) | Dtsch Med Wochenschr | Acute effect of metoclopramide on oesophageal motility in diabetic patients |
| [8179003](https://pubmed.ncbi.nlm.nih.gov/8179003/) | 1994 | Animal study | Am J Physiol | Compared contractile mechanisms of cisapride, metoclopramide and domperidone on gastroduodenal emptying in dogs |
| [6146199](https://pubmed.ncbi.nlm.nih.gov/6146199/) | 1984 | Preclinical | Scand J Gastroenterol Suppl | Compared prokinetic drugs, including metoclopramide, on antroduodenal coordination in guinea-pig tissue and in dogs |
| [18321441](https://pubmed.ncbi.nlm.nih.gov/18321441/) | 2008 | Review | Curr Treat Options Gastroenterol | General overview of nausea and vomiting evaluation and management |

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2690497 | Medsurge | Metoclopramide hydrochloride | Inj 5 mg per ml, 2 ml ampoule | Yes |
| 2528878 | Metoclopramide Actavis 10 | Metoclopramide hydrochloride | Tab 10 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

## Safety Considerations

Please refer to the package insert for safety information.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction score is high (0.9990), but there are no clinical trials and no publication that directly studies metoclopramide in gastroduodenitis, so the evidence level is L5. The available literature addresses motility rather than the predicted disease, and package insert safety data has not yet been obtained.

**To proceed, the following is needed:**
- Studies or trials that directly test metoclopramide in gastroduodenitis
- Package insert warnings and contraindications from Medsafe, to allow safety screening
- Mechanism of action data to support the mechanistic link to the predicted disease
- Review of whether the approved routes and dosage forms (injection and tablet) suit the proposed use

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Detailed mechanism of action data for metoclopramide is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Reglan (metoclopramide hydrochloride) prescribing information, ANI Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=de55c133-eb08-4a35-91a2-5dc093027397) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

